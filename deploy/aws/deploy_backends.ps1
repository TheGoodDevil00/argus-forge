param(
    [string]$StackName = "argus-edge-backend",
    [string]$Region = "ap-south-1",
    [string]$Profile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { "default" }),
    [string]$VpcId = $env:ARGUS_AWS_VPC_ID,
    [string]$SubnetId = $env:ARGUS_AWS_SUBNET_ID,
    [string]$RouteTableId = $env:ARGUS_AWS_ROUTE_TABLE_ID,
    [string]$InstanceType = "m7i-flex.large",
    [string]$AllowedWebOrigin = "*",
    [string]$UpdateCors = "",
    [switch]$Teardown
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
        [int]$TimeoutSeconds = 600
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

$null = Invoke-NativeQuiet { aws sts get-caller-identity --profile $Profile }
if ($LASTEXITCODE -ne 0) {
    throw "AWS credentials missing/expired for profile '$Profile'. Run: aws login --profile $Profile"
}

$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

if ($Teardown) {
    $outputs = Get-StackOutputs
    $bucket = $outputs["ArtifactBucketName"]
    if ($bucket) {
        Write-Host "Emptying S3 bucket '$bucket'..."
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
    aws cloudformation delete-stack --stack-name $StackName --region $Region --profile $Profile
    aws cloudformation wait stack-delete-complete --stack-name $StackName --region $Region --profile $Profile
    Write-Host "Stack '$StackName' deleted cleanly." -ForegroundColor Green
    exit 0
}

if ($UpdateCors -ne "") {
    $outputs = Get-StackOutputs
    $instanceId = $outputs["BackendInstanceId"]
    $pubIp = $outputs["BackendPublicIp"]
    $hostDomain = ($pubIp -replace '\.', '-') + ".sslip.io"
    $caddyCmd = @(
        "set -euo pipefail",
        "cat <<'EOF' > /opt/argus/Caddyfile",
        "$hostDomain {",
        "  header Access-Control-Allow-Origin `"$UpdateCors`"",
        "  header Access-Control-Expose-Headers `"x-request-id, server-timing, cache-control, content-encoding`"",
        "  header Timing-Allow-Origin `"*`"",
        "  @preflight method OPTIONS",
        "  handle @preflight {",
        "    header Access-Control-Allow-Methods `"GET, POST, OPTIONS`"",
        "    header Access-Control-Allow-Headers `"Idempotency-Key, X-Request-Id, Content-Type, Accept`"",
        "    header Access-Control-Max-Age `"86400`"",
        "    respond `"`" 204",
        "  }",
        "  handle_path /go/* {",
        "    reverse_proxy 127.0.0.1:9001",
        "  }",
        "  handle_path /rust/* {",
        "    reverse_proxy 127.0.0.1:9002",
        "  }",
        "  handle_path /python/* {",
        "    reverse_proxy 127.0.0.1:9000",
        "  }",
        "  handle {",
        "    reverse_proxy 127.0.0.1:9001",
        "  }",
        "}",
        "EOF",
        "docker exec argus-caddy caddy reload --config /etc/caddy/Caddyfile"
    )
    $res = Invoke-SsmShell -InstanceId $instanceId -Commands $caddyCmd -TimeoutSeconds 60
    if ($res.Status -ne "Success") {
        throw "CORS update failed: $($res.StandardErrorContent)"
    }
    Write-Host "Updated Caddy CORS origin to '$UpdateCors' on https://$hostDomain" -ForegroundColor Green
    exit 0
}

# Check if stack already exists to reuse ArtifactBucketName (or clean up ROLLBACK_COMPLETE)
$bucketName = ""
$existingRaw = Invoke-NativeQuiet {
    aws cloudformation describe-stacks --stack-name $StackName --region $Region --profile $Profile --output json
}
if ($LASTEXITCODE -eq 0 -and $existingRaw) {
    $st = (($existingRaw -join "`n") | ConvertFrom-Json).Stacks[0]
    if ($st.StackStatus -eq "ROLLBACK_COMPLETE") {
        Write-Host "Cleaning up previous ROLLBACK_COMPLETE stack '$StackName'..." -ForegroundColor Yellow
        aws cloudformation delete-stack --stack-name $StackName --region $Region --profile $Profile
        aws cloudformation wait stack-delete-complete --stack-name $StackName --region $Region --profile $Profile
    } else {
        foreach ($p in $st.Parameters) {
            if ($p.ParameterKey -eq "ArtifactBucketName") { $bucketName = $p.ParameterValue }
        }
    }
}
if (-not $bucketName) {
    $acct = aws sts get-caller-identity --profile $Profile --query "Account" --output text
    $bucketName = "argus-edge-$acct-$Region-" + (Get-Date -Format "yyyyMMddHHmm")
}

$amiPath = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
if ($InstanceType -match "^(t4g|c8g|m8g|c7g|m7g)") {
    $amiPath = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

# Skip creating S3 Gateway Endpoint if VPC already has one
$existingVpce = aws ec2 describe-vpc-endpoints `
    --profile $Profile `
    --region $Region `
    --filters "Name=vpc-id,Values=$VpcId" "Name=service-name,Values=com.amazonaws.$Region.s3" `
    --query "VpcEndpoints[0].VpcEndpointId" `
    --output text
if ($existingVpce -and $existingVpce -ne "None") {
    Write-Host "Reusing existing S3 Gateway Endpoint '$existingVpce' on $VpcId" -ForegroundColor Cyan
    $effectiveRouteTableId = ""
} else {
    $effectiveRouteTableId = $RouteTableId
}

$templatePath = Join-Path $PSScriptRoot "argus-edge-backend.yaml"
Write-Host "[1/5] Deploying CloudFormation stack '$StackName' ($InstanceType in $SubnetId)..." -ForegroundColor Cyan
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
        RouteTableId=$effectiveRouteTableId `
        InstanceType=$InstanceType `
        AmiId=$amiPath `
        ArtifactBucketName=$bucketName `
        AllowedWebOrigin=$AllowedWebOrigin
if ($LASTEXITCODE -ne 0) {
    throw "CloudFormation deploy failed."
}

$outputs = Get-StackOutputs
$instanceId = $outputs["BackendInstanceId"]
$pubIp = $outputs["BackendPublicIp"]
$privIp = $outputs["BackendPrivateIp"]
$bucket = $outputs["ArtifactBucketName"]
$hostDomain = ($pubIp -replace '\.', '-') + ".sslip.io"
$apiOrigin = "https://$hostDomain"

Write-Host "Stack ready: Instance=$instanceId PublicIP=$pubIp PrivateIP=$privIp Bucket=$bucket" -ForegroundColor Green

Write-Host "[2/5] Packaging source (and prebuilt Docker images if available locally) -> s3://$bucket/..." -ForegroundColor Cyan
$tmpTar = Join-Path $env:TEMP "argus-src-$StackName.tar.gz"
if (Test-Path $tmpTar) { Remove-Item $tmpTar -Force }
Push-Location $repoRoot
try {
    tar -czf $tmpTar `
        --exclude=".git" `
        --exclude=".venv" `
        --exclude="target" `
        --exclude="node_modules" `
        --exclude="temp" `
        --exclude="web/dist" `
        --exclude="*.log" `
        --exclude="*.gz" `
        .
    if ($LASTEXITCODE -ne 0) { throw "tar packaging failed" }
} finally {
    Pop-Location
}
aws s3 cp $tmpTar "s3://$bucket/argus-src.tar.gz" --region $Region --profile $Profile
if ($LASTEXITCODE -ne 0) { throw "S3 upload failed" }
Remove-Item $tmpTar -Force -ErrorAction SilentlyContinue

$hasPrebuiltImages = $false
$imgCheck = Invoke-NativeQuiet {
    docker image inspect argus-python-http-bench:latest argus-go-bench:latest argus-rust-bench:latest --format "{{.Architecture}}"
}
if ($LASTEXITCODE -eq 0 -and $imgCheck) {
    $tmpImgTar = Join-Path $env:TEMP "argus-images-$StackName.tar"
    $tmpImgGz = "$tmpImgTar.gz"
    Remove-Item $tmpImgTar, $tmpImgGz -Force -ErrorAction SilentlyContinue
    Write-Host "Saving prebuilt local Docker images (python, go, rust)..." -ForegroundColor Cyan
    docker save -o $tmpImgTar argus-python-http-bench:latest argus-go-bench:latest argus-rust-bench:latest
    if ($LASTEXITCODE -eq 0) {
        # Compress with python gzip so no external gzip.exe is required on Windows.
        python -c "import gzip, shutil; f_in=open(r'$tmpImgTar','rb'); f_out=gzip.open(r'$tmpImgGz','wb',compresslevel=6); shutil.copyfileobj(f_in,f_out); f_in.close(); f_out.close()"
        if ($LASTEXITCODE -eq 0 -and (Test-Path $tmpImgGz)) {
            aws s3 cp $tmpImgGz "s3://$bucket/argus-images.tar.gz" --region $Region --profile $Profile
            if ($LASTEXITCODE -eq 0) { $hasPrebuiltImages = $true }
        }
    }
    Remove-Item $tmpImgTar, $tmpImgGz -Force -ErrorAction SilentlyContinue
}

Write-Host "[3/5] Waiting for SSM agent on $instanceId..." -ForegroundColor Cyan
$ssmReady = $false
for ($i = 0; $i -lt 36; $i++) {
    $ping = aws ssm describe-instance-information `
        --region $Region `
        --profile $Profile `
        --filters "Key=InstanceIds,Values=$instanceId" `
        --query "InstanceInformationList[0].PingStatus" `
        --output text 2>$null
    if ($ping -eq "Online") {
        $ssmReady = $true
        break
    }
    Start-Sleep -Seconds 5
}
if (-not $ssmReady) {
    throw "SSM agent did not come online on $instanceId within 3 minutes."
}

Write-Host "[4/5] Building and starting Postgres, PgBouncer, Mailpit, Python/Go/Rust backends, and Caddy HTTPS via SSM..." -ForegroundColor Cyan
$bootstrapScript = @"
set -euo pipefail
for i in `$(seq 1 30); do
  if command -v docker >/dev/null 2>&1 && systemctl is-active --quiet docker; then break; fi
  sleep 2
done

rm -rf /opt/argus/src
mkdir -p /opt/argus/src /opt/argus/caddy_data /opt/argus/caddy_config
aws s3 cp s3://$bucket/argus-src.tar.gz /tmp/argus-src.tar.gz
tar -xzf /tmp/argus-src.tar.gz -C /opt/argus/src
rm -f /tmp/argus-src.tar.gz

docker network create argus-net 2>/dev/null || true

docker rm -f argus-postgres argus-pgbouncer argus-mailpit argus-python argus-go argus-rust argus-caddy 2>/dev/null || true

docker run -d --name argus-postgres --network argus-net --restart unless-stopped \
  -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=argus \
  -e POSTGRES_PASSWORD=argus \
  -e POSTGRES_DB=argus_forge \
  postgres:16-alpine

for i in `$(seq 1 30); do
  if docker exec argus-postgres pg_isready -U argus -d argus_forge >/dev/null 2>&1; then break; fi
  sleep 1
done

docker exec argus-postgres psql -U argus -d argus_forge -c "ALTER ROLE argus SET statement_timeout = '15s'; ALTER ROLE argus SET lock_timeout = '5s';"

docker run -d --name argus-pgbouncer --network argus-net --restart unless-stopped \
  -p 127.0.0.1:6432:5432 \
  -e DB_USER=argus \
  -e DB_PASSWORD=argus \
  -e DB_HOST=argus-postgres \
  -e DB_NAME=argus_forge \
  -e POOL_MODE=transaction \
  -e AUTH_TYPE=scram-sha-256 \
  -e MAX_CLIENT_CONN=300 \
  -e DEFAULT_POOL_SIZE=30 \
  -e MAX_PREPARED_STATEMENTS=200 \
  -e ADMIN_USERS=postgres,argus \
  edoburu/pgbouncer:v1.26.1-p0

docker run -d --name argus-mailpit --network argus-net --restart unless-stopped \
  -p 127.0.0.1:1025:1025 -p 127.0.0.1:8025:8025 \
  -e MP_MAX_MESSAGES=1000 \
  axllent/mailpit:latest

cd /opt/argus/src
if aws s3 ls s3://$bucket/argus-images.tar.gz >/dev/null 2>&1; then
  aws s3 cp s3://$bucket/argus-images.tar.gz /tmp/argus-images.tar.gz
  docker load -i /tmp/argus-images.tar.gz
  rm -f /tmp/argus-images.tar.gz
else
  docker build -f benchmarks/Dockerfile.python-bench -t argus-python-http-bench:latest .
  docker build -f go/benchmarks/Dockerfile.bench -t argus-go-bench:latest go
  docker build -f rust/benchmarks/Dockerfile.bench -t argus-rust-bench:latest .
fi

docker run -d --name argus-python --network argus-net --restart unless-stopped \
  -p 127.0.0.1:9000:9000 \
  -e ARGUS_DB_DSN="postgresql+asyncpg://argus:argus@argus-pgbouncer:5432/argus_forge" \
  -e ARGUS_PGBOUNCER=1 \
  -e ARGUS_DB_USE_NULL_POOL=false \
  -e ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS=true \
  -e ARGUS_DB_STATEMENT_TIMEOUT_MS=0 \
  -e ARGUS_DB_LOCK_TIMEOUT_MS=0 \
  -e ARGUS_SMTP_HOST=argus-mailpit \
  -e ARGUS_SMTP_PORT=1025 \
  -e ARGUS_POOL_SIZE=12 \
  -e ARGUS_MAX_OVERFLOW=6 \
  -e ARGUS_LIMITER_CAP=32 \
  -e ARGUS_RATE_PER_SEC=5000 \
  -e ARGUS_RATE_CAP=1000 \
  -e ARGUS_ENABLE_OUTBOX_RELAY=0 \
  argus-python-http-bench:latest

docker run -d --name argus-go --network argus-net --restart unless-stopped \
  -p 127.0.0.1:9001:9001 \
  -e ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS=true \
  -e ARGUS_DB_STATEMENT_TIMEOUT_MS=0 \
  -e ARGUS_DB_LOCK_TIMEOUT_MS=0 \
  -e ARGUS_POOL_SIZE=24 \
  -e ARGUS_MAX_OVERFLOW=12 \
  -e ARGUS_LIMITER_CAP=64 \
  -e ARGUS_RATE_PER_SEC=10000 \
  -e ARGUS_RATE_CAP=2000 \
  -e ARGUS_RELAY_CONCURRENCY=10 \
  -e ARGUS_ENABLE_OUTBOX_RELAY=1 \
  argus-go-bench:latest \
  --mode http_e2e_server --host 0.0.0.0 --port 9001 \
  --dsn "postgresql://argus:argus@argus-pgbouncer:5432/argus_forge" \
  --pgbouncer --smtp-host argus-mailpit --smtp-port 1025

docker run -d --name argus-rust --network argus-net --restart unless-stopped \
  -p 127.0.0.1:9002:9002 \
  -e ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS=true \
  -e ARGUS_DB_STATEMENT_TIMEOUT_MS=0 \
  -e ARGUS_DB_LOCK_TIMEOUT_MS=0 \
  -e ARGUS_POOL_SIZE=24 \
  -e ARGUS_MAX_OVERFLOW=12 \
  -e ARGUS_LIMITER_CAP=64 \
  -e ARGUS_RATE_PER_SEC=10000 \
  -e ARGUS_RATE_CAP=2000 \
  -e ARGUS_ENABLE_OUTBOX_RELAY=0 \
  argus-rust-bench:latest \
  --mode http_e2e_server --host 0.0.0.0 --port 9002 \
  --dsn "postgresql://argus:argus@argus-pgbouncer:5432/argus_forge" \
  --pgbouncer --smtp-host argus-mailpit --smtp-port 1025

for p in 9000 9001 9002; do
  for i in `$(seq 1 30); do
    if curl -fsS http://127.0.0.1:`$p/healthz >/dev/null 2>&1; then break; fi
    sleep 1
  done
  curl -fsS http://127.0.0.1:`$p/healthz
  echo ""
done

cat <<'EOF' > /opt/argus/Caddyfile
$hostDomain {
  header Access-Control-Allow-Origin "$AllowedWebOrigin"
  header Access-Control-Expose-Headers "x-request-id, server-timing, cache-control, content-encoding"
  header Timing-Allow-Origin "*"
  @preflight method OPTIONS
  handle @preflight {
    header Access-Control-Allow-Methods "GET, POST, OPTIONS"
    header Access-Control-Allow-Headers "Idempotency-Key, X-Request-Id, Content-Type, Accept"
    header Access-Control-Max-Age "86400"
    respond "" 204
  }
  handle_path /go/* {
    reverse_proxy 127.0.0.1:9001
  }
  handle_path /rust/* {
    reverse_proxy 127.0.0.1:9002
  }
  handle_path /python/* {
    reverse_proxy 127.0.0.1:9000
  }
  handle {
    reverse_proxy 127.0.0.1:9001
  }
}
EOF

docker run -d --name argus-caddy --network host --restart unless-stopped \
  -v /opt/argus/Caddyfile:/etc/caddy/Caddyfile:ro \
  -v /opt/argus/caddy_data:/data \
  -v /opt/argus/caddy_config:/config \
  caddy:2-alpine

sleep 5
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Image}}"
"@

$ssmRes = Invoke-SsmShell -InstanceId $instanceId -Commands @($bootstrapScript) -TimeoutSeconds 900
if ($ssmRes.Status -ne "Success") {
    Write-Host $ssmRes.StandardOutputContent
    throw "Backend bootstrap failed: $($ssmRes.StandardErrorContent)"
}
Write-Host $ssmRes.StandardOutputContent

Write-Host "[5/5] Verifying external HTTPS endpoints ($apiOrigin/{go,rust,python}/healthz)..." -ForegroundColor Cyan
$verified = $false
for ($i = 0; $i -lt 18; $i++) {
    try {
        $rGo = curl.exe -fsS "$apiOrigin/go/healthz" 2>$null
        $rRs = curl.exe -fsS "$apiOrigin/rust/healthz" 2>$null
        $rPy = curl.exe -fsS "$apiOrigin/python/healthz" 2>$null
        if ($LASTEXITCODE -eq 0 -and $rGo -and $rRs -and $rPy) {
            Write-Host "Go     : $rGo"
            Write-Host "Rust   : $rRs"
            Write-Host "Python : $rPy"
            $verified = $true
            break
        }
    } catch {}
    Start-Sleep -Seconds 5
}
if (-not $verified) {
    Write-Warning "HTTPS TLS issuance may still be stabilizing; check 'curl -i $apiOrigin/go/healthz' shortly."
}

Write-Host "`nApiOriginUrl=$apiOrigin" -ForegroundColor Green
