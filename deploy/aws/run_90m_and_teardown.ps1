param(
    [string]$StackName = "argus-edge-backend",
    [string]$Region = "ap-south-1",
    [string]$Profile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { "default" }),
    [int]$DurationSeconds = 5400,
    # 15 req/s * 5400s = 81,000 reqs -> safely under Cloudflare Workers Free 100k/day limit (cache hits count toward CF reqs).
    [double]$Rate = 15.0,
    [int]$Concurrency = 12,
    [int]$Items = 1500,
    [double]$ZipfExponent = 1.15,
    [switch]$SkipCorrectness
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
        [int]$TimeoutSeconds = 180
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

# Prevent Windows from sleeping while orchestrating the 90-minute soak and final teardown.
Add-Type -TypeDefinition @"
using System;
using System.Runtime.InteropServices;
public static class ArgusPowerMgmt {
    [DllImport("kernel32.dll", CharSet = CharSet.Auto, SetLastError = true)]
    public static extern uint SetThreadExecutionState(uint esFlags);
}
"@ -ErrorAction SilentlyContinue | Out-Null

$ES_CONTINUOUS = [uint32]::Parse("80000000", [System.Globalization.NumberStyles]::HexNumber)
$ES_SYSTEM_REQUIRED = [uint32]1
$null = [ArgusPowerMgmt]::SetThreadExecutionState($ES_CONTINUOUS -bor $ES_SYSTEM_REQUIRED)

$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$summaryDir = Join-Path $repoRoot "temp\cache_bench_summary"
New-Item -ItemType Directory -Force -Path $summaryDir | Out-Null

$null = Invoke-NativeQuiet { aws sts get-caller-identity --profile $Profile }
if ($LASTEXITCODE -ne 0) {
    throw "AWS credentials missing/expired for profile '$Profile'. Run: aws login --profile $Profile"
}

$outputs = Get-StackOutputs
$instanceId = $outputs["BackendInstanceId"]
$bucket = $outputs["ArtifactBucketName"]
$failsafeSeconds = $DurationSeconds + 900

Write-Host "=== Unattended Cache Soak & Guaranteed Teardown ===" -ForegroundColor Cyan
Write-Host "Stack       : $StackName ($Region) | Instance: $instanceId"
Write-Host "Soak Target : ${DurationSeconds}s ($([Math]::Round($DurationSeconds / 60.0, 1)) min) @ ${Rate} req/s (~$([int]($DurationSeconds * $Rate)) reqs total, under CF 100k/day free limit)"
Write-Host "Failsafe    : EC2 auto-terminate at +${failsafeSeconds}s + local finally{} full CloudFormation teardown"
Write-Host ""

$exitCode = 0
try {
    # Arm hardware-level failsafe inside AWS so compute+EBS stop billing even if laptop loses network.
    Write-Host "[1/6] Arming EC2 terminate-on-shutdown & +${failsafeSeconds}s remote dead-man switch..." -ForegroundColor Cyan
    aws ec2 modify-instance-attribute `
        --instance-id $instanceId `
        --instance-initiated-shutdown-behavior terminate `
        --region $Region `
        --profile $Profile
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to set InstanceInitiatedShutdownBehavior=terminate on $instanceId"
    }

    $armRes = Invoke-SsmShell -InstanceId $instanceId -Commands @(
        "if [ -f /var/run/argus_failsafe.pid ]; then kill `$(cat /var/run/argus_failsafe.pid) 2>/dev/null || true; fi",
        "nohup bash -c 'sleep $failsafeSeconds && /sbin/shutdown -h now' >/var/log/argus_failsafe.log 2>&1 < /dev/null & echo `$! > /var/run/argus_failsafe.pid",
        "cat /var/run/argus_failsafe.pid && ps -p `$(cat /var/run/argus_failsafe.pid) -o pid,args="
    ) -TimeoutSeconds 60
    if ($armRes.Status -ne "Success") {
        throw "Failed to arm remote shutdown failsafe: $($armRes.StandardErrorContent)"
    }
    Write-Host "Armed EC2 failsafe: $($armRes.StandardOutputContent.Trim())" -ForegroundColor Green

    if (-not $SkipCorrectness) {
        Write-Host "[2/6] Running 24-loop cache correctness suite (purge + TTL expiry)..." -ForegroundColor Cyan
        & (Join-Path $PSScriptRoot "cf_cache_soak.ps1") -Action correctness -Iterations 24 -StackName $StackName -Region $Region -Profile $Profile
        if ($LASTEXITCODE -ne 0) { throw "Correctness suite failed" }
    } else {
        Write-Host "[2/6] Skipping correctness suite (-SkipCorrectness)." -ForegroundColor DarkYellow
    }

    Write-Host "[3/6] Starting remote ${DurationSeconds}s Zipfian soak..." -ForegroundColor Cyan
    & (Join-Path $PSScriptRoot "cf_cache_soak.ps1") `
        -Action start `
        -StackName $StackName `
        -Region $Region `
        -Profile $Profile `
        -DurationSeconds $DurationSeconds `
        -Rate $Rate `
        -Concurrency $Concurrency `
        -Items $Items `
        -ZipfExponent $ZipfExponent
    if ($LASTEXITCODE -ne 0) { throw "Failed to start remote soak" }

    Write-Host "[4/6] Polling remote soak every 60s (keeps AWS login session active; raw logs stay on EC2)..." -ForegroundColor Cyan
    $pollDeadline = (Get-Date).AddSeconds($DurationSeconds + 600)
    $finished = $false
    while ((Get-Date) -lt $pollDeadline) {
        Start-Sleep -Seconds 60
        try {
            $res = Invoke-SsmShell -InstanceId $instanceId -Commands @(
                "if pgrep -af 'cache_soak_runner.py soak' >/dev/null; then echo 'STATUS=RUNNING'; else echo 'STATUS=FINISHED'; fi",
                "tail -n 1 /opt/argus/cache_bench/timeline.ndjson 2>/dev/null || echo 'no window yet'"
            ) -TimeoutSeconds 60
            $outText = $res.StandardOutputContent.Trim()
            Write-Host "[$(Get-Date -Format 'HH:mm:ss')] $outText"
            if ($outText -match "STATUS=FINISHED") {
                $finished = $true
                break
            }
        } catch {
            Write-Warning "[$(Get-Date -Format 'HH:mm:ss')] Transient poll error (retrying): $_"
        }
    }
    if (-not $finished) {
        throw "Remote soak did not finish within $($DurationSeconds + 600)s timeout."
    }

    Write-Host "[5/6] Reducing large raw logs remotely & downloading ONLY compact summary..." -ForegroundColor Cyan
    & (Join-Path $PSScriptRoot "cf_cache_soak.ps1") -Action summary -StackName $StackName -Region $Region -Profile $Profile
    if ($LASTEXITCODE -ne 0) { throw "Remote summarization/download failed" }

    Write-Host "[6/6] Verifying pulled summary integrity & zero raw-log download..." -ForegroundColor Cyan
    $sumJsonPath = Join-Path $summaryDir "cache_soak_summary.json"
    $sumMdPath = Join-Path $summaryDir "cache_soak_summary.md"
    $rawLocalPath = Join-Path $summaryDir "raw_requests.ndjson"
    if (Test-Path $rawLocalPath) {
        throw "Raw log $rawLocalPath unexpectedly exists locally; remote-only processing failed!"
    }
    if (-not (Test-Path $sumJsonPath) -or -not (Test-Path $sumMdPath)) {
        throw "Missing downloaded summary files in $summaryDir"
    }
    $sumSize = (Get-Item $sumJsonPath).Length
    if ($sumSize -gt 524288) {
        throw "Summary JSON unexpectedly huge ($sumSize bytes); check log filtering."
    }

    $summary = (Get-Content $sumJsonPath -Raw) | ConvertFrom-Json
    $reqs = [int]$summary.traffic.total_edge_requests
    $errs = [int]$summary.traffic.errors
    $hitPct = [double]$summary.cache.overall_hit_ratio_pct
    $origBytesPerReq = [double]$summary.egress.origin_bytes_per_edge_req
    $edgeBytesPerReq = [double]$summary.egress.edge_bytes_per_req
    $redPct = [double]$summary.egress.linear_origin_cost_reduction_pct
    $windows = @($summary.timeline).Count

    if ($reqs -le 0 -or $origBytesPerReq -le 0 -or $hitPct -le 0) {
        throw "Summary validation failed: reqs=$reqs hitPct=$hitPct originBytesPerReq=$origBytesPerReq"
    }
    if ($errs -gt 0) {
        Write-Warning "Detected $errs HTTP errors during soak (review $sumJsonPath)."
    }
    if (-not $SkipCorrectness) {
        $corrJsonPath = Join-Path $summaryDir "correctness_summary.json"
        if (-not (Test-Path $corrJsonPath)) { throw "Missing $corrJsonPath" }
        $corr = (Get-Content $corrJsonPath -Raw) | ConvertFrom-Json
        if ([int]$corr.failed -ne 0) {
            throw "Correctness checks had $($corr.failed) failures out of $($corr.iterations_total)"
        }
        Write-Host "Verified Correctness : $($corr.passed)/$($corr.iterations_total) passed ($($corr.pass_rate_pct)%)" -ForegroundColor Green
    }

    $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
    $archiveDir = Join-Path $summaryDir "verified_$stamp"
    New-Item -ItemType Directory -Force -Path $archiveDir | Out-Null
    Copy-Item $sumJsonPath, $sumMdPath -Destination $archiveDir -Force
    if (Test-Path (Join-Path $summaryDir "correctness_summary.json")) {
        Copy-Item (Join-Path $summaryDir "correctness_summary.json"), (Join-Path $summaryDir "correctness_summary.md") -Destination $archiveDir -Force
    }

    Write-Host "Verified 90m Summary : reqs=$reqs errs=$errs hit_ratio=${hitPct}% windows=$windows edge=${edgeBytesPerReq}B/req origin_egress=${origBytesPerReq}B/req reduction=${redPct}%" -ForegroundColor Green
    Write-Host "Archived Reports     : $archiveDir" -ForegroundColor Green
} catch {
    $exitCode = 1
    Write-Error "Run error: $_"
} finally {
    Write-Host "`n[TEARDOWN] Deleting all billable AWS resources in stack '$StackName'..." -ForegroundColor Yellow
    $teardownOk = $false
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        try {
            & (Join-Path $PSScriptRoot "deploy_backends.ps1") -StackName $StackName -Region $Region -Profile $Profile -Teardown
            if ($LASTEXITCODE -eq 0) {
                $teardownOk = $true
                break
            }
        } catch {
            Write-Warning "Teardown attempt $attempt failed: $_"
        }
        Start-Sleep -Seconds 10
    }

    # Final billing-safety audit across EC2, EBS, and CloudFormation.
    $remInstances = Invoke-NativeQuiet {
        aws ec2 describe-instances --region $Region --profile $Profile `
            --filters "Name=instance-state-name,Values=pending,running,stopping,stopped" `
            --query "Reservations[*].Instances[*].InstanceId" --output text
    }
    $remVolumes = Invoke-NativeQuiet {
        aws ec2 describe-volumes --region $Region --profile $Profile `
            --query "Volumes[*].VolumeId" --output text
    }
    Write-Host "Post-teardown audit -> TeardownSucceeded=$teardownOk | NonTerminatedEC2='$($remInstances -join ',')' | RemainingEBS='$($remVolumes -join ',')'" -ForegroundColor $(if ($teardownOk -and -not $remInstances -and -not $remVolumes) { "Green" } else { "Red" })

    $null = [ArgusPowerMgmt]::SetThreadExecutionState($ES_CONTINUOUS)
}

exit $exitCode
