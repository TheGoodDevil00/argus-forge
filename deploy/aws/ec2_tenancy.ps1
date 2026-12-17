param(
    [ValidateSet("up","profile","test","suite","calibrate","extend","status","collect","teardown")]
    [string]$Action = "status",

    [string]$StackName = "argus-go-tenancy",
    [string]$Region = "ap-south-1",
    [string]$Profile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { "default" }),
    [string]$VpcId = $env:ARGUS_AWS_VPC_ID,
    [string]$SubnetId = $env:ARGUS_AWS_SUBNET_ID,
    [string]$DbInstanceType = "m7i-flex.large",
    [string]$BackendInstanceType = "c7i-flex.large",
    [string]$LoadGenInstanceType = "c7i-flex.large",
    [int]$DbVolumeSizeGiB = 60,
    [int]$LoadGenVolumeSizeGiB = 40,

    [string]$ServerProfile = "P0",
    [string]$Image = "tenancy",
    [string]$TestId = "",
    [string]$Suite = "",
    [double]$Hours = 5.0,
    [int]$TelemetryIntervalMinutes = 30,
    [switch]$KeepStack
)

$ErrorActionPreference = "Stop"

$awsBin = Join-Path $env:LOCALAPPDATA "Programs\Amazon\AWSCLIV2"
if ((Test-Path $awsBin) -and ($env:Path -notlike "*$awsBin*")) {
    $env:Path = "$awsBin;$env:Path"
}

$RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$TempDir = Join-Path $RepoRoot "temp\tenancy"
$StatePath = Join-Path $TempDir "campaign_state.json"
$LedgerPath = Join-Path $TempDir "ledger.jsonl"
$MatrixPath = Join-Path $RepoRoot "benchmarks\tenancy\test_matrix.json"
$GenMatrixPy = Join-Path $RepoRoot "benchmarks\tenancy\gen_matrix.py"
$AnalyzePy = Join-Path $RepoRoot "benchmarks\tenancy\analyze_tenancy.py"
$PublishPy = Join-Path $RepoRoot "benchmarks\tenancy\publish_summary.py"
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
New-Item -ItemType Directory -Force -Path $TempDir | Out-Null

function Invoke-NativeQuiet {
    param([scriptblock]$Block)
    $prev = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try { & $Block 2>$null } finally { $ErrorActionPreference = $prev }
}

function Write-Utf8File([string]$Path, [string]$Text) {
    $dir = Split-Path -Parent $Path
    if ($dir) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
    [System.IO.File]::WriteAllText($Path, ($Text -replace "`r`n", "`n"), $Utf8NoBom)
}

function Load-State {
    if (Test-Path $StatePath) {
        return (Get-Content -Raw $StatePath | ConvertFrom-Json)
    }
    return [pscustomobject]@{
        stack = $StackName; bucket = ""; C = $null; R_HIGH = $null; R_LOW = $null
        N_CAP = $null; R_CAP = $null; limiting_criterion = $null
        current_profile = ""; current_image = ""; sessions = @()
    }
}

function Save-State($st) {
    Write-Utf8File $StatePath ($st | ConvertTo-Json -Depth 10)
}

function Append-Ledger($obj) {
    $line = ($obj | ConvertTo-Json -Depth 10 -Compress) + "`n"
    [System.IO.File]::AppendAllText($LedgerPath, $line, $Utf8NoBom)
}

function Get-StackOutputs {
    $raw = aws cloudformation describe-stacks --stack-name $StackName --region $Region --profile $Profile --query "Stacks[0].Outputs" --output json
    if ($LASTEXITCODE -ne 0) { throw "Could not describe CloudFormation stack '$StackName' in '$Region'." }
    $map = @{}
    foreach ($item in (($raw -join "`n") | ConvertFrom-Json)) { $map[$item.OutputKey] = $item.OutputValue }
    return $map
}

function Invoke-SsmShell {
    param([string]$InstanceId, [string[]]$Commands, [int]$TimeoutSeconds = 300)
    $tmp = [System.IO.Path]::GetTempFileName()
    try {
        $payload = @{ commands = $Commands } | ConvertTo-Json -Depth 5
        [System.IO.File]::WriteAllText($tmp, $payload, $Utf8NoBom)
        $cmdId = aws ssm send-command --region $Region --profile $Profile --instance-ids $InstanceId `
            --document-name "AWS-RunShellScript" --timeout-seconds $TimeoutSeconds `
            --parameters "file://$tmp" --query "Command.CommandId" --output text
        if ($LASTEXITCODE -ne 0) { throw "aws ssm send-command failed for $InstanceId" }

        $deadline = (Get-Date).AddSeconds($TimeoutSeconds + 30)
        while ((Get-Date) -lt $deadline) {
            Start-Sleep -Seconds 3
            $invRaw = Invoke-NativeQuiet {
                aws ssm get-command-invocation --region $Region --profile $Profile `
                    --command-id $cmdId.Trim() --instance-id $InstanceId --output json
            }
            if ($LASTEXITCODE -eq 0 -and $invRaw) {
                $inv = ($invRaw -join "`n") | ConvertFrom-Json
                if ($inv.Status -in @("Success", "Failed", "Cancelled", "TimedOut")) { return $inv }
            }
        }
        throw "SSM command $cmdId on $InstanceId timed out."
    } finally {
        Remove-Item $tmp -Force -ErrorAction SilentlyContinue
    }
}

function Get-NodeId([hashtable]$Out, [string]$Node) {
    switch ($Node) {
        "db"      { return $Out["DbInstanceId"] }
        "backend" { return $Out["BackendInstanceId"] }
        "loadgen" { return $Out["LoadGenInstanceId"] }
        default   { throw "Unknown node: $Node" }
    }
}

function Invoke-Remote {
    param([hashtable]$Out, [string]$Node, [string]$Script, [string[]]$ScriptArgs = @(), [int]$TimeoutSeconds = 300, [switch]$Sync)
    $id = Get-NodeId $Out $Node
    $bucket = $Out["ArtifactBucketName"]
    $argStr = ($ScriptArgs | ForEach-Object { "'$_'" }) -join " "
    $cmds = @()
    if ($Sync) {
        $cmds += "mkdir -p /opt/argus/remote /var/log/argus"
        $cmds += "aws s3 cp s3://$bucket/tenancy/remote/ /opt/argus/remote/ --recursive --quiet"
        $cmds += "find /opt/argus/remote -type f \( -name '*.sh' -o -name '*.py' -o -name '*.sql' -o -name '*.env' \) -exec sed -i 's/\r$//' {} +"
        $cmds += "find /opt/argus/remote -type f -name '*.sh' -exec chmod +x {} +"
    }
    $cmds += "bash /opt/argus/remote/$Script $argStr"
    $inv = Invoke-SsmShell -InstanceId $id -Commands $cmds -TimeoutSeconds $TimeoutSeconds
    if ($inv.Status -ne "Success") {
        throw "Remote $Node/$Script failed ($($inv.Status)):`nSTDERR: $($inv.StandardErrorContent)`nSTDOUT: $($inv.StandardOutputContent)"
    }
    return $inv.StandardOutputContent.Trim()
}

function Publish-Telemetry {
    param(
        [string]$EventKind,
        [string]$TestId = "",
        [string]$SuiteName = "",
        [string]$Note = "",
        [string]$VerdictFile = "",
        [string]$BeTail = "",
        [string]$DbTail = "",
        [string]$LgTail = "",
        [int]$FailsafeEpoch = 0
    )
    if (-not (Test-Path $PublishPy)) { return }
    try {
        $pyArgs = @($PublishPy, "--event", $EventKind, "--state", $StatePath)
        if ($TestId)              { $pyArgs += @("--test", $TestId) }
        if ($SuiteName)           { $pyArgs += @("--suite", $SuiteName) }
        if ($Note)                { $pyArgs += @("--note", $Note) }
        if ($VerdictFile)         { $pyArgs += @("--verdict-file", $VerdictFile) }
        if ($BeTail)              { $pyArgs += @("--be-tail", $BeTail) }
        if ($DbTail)              { $pyArgs += @("--db-tail", $DbTail) }
        if ($LgTail)              { $pyArgs += @("--lg-tail", $LgTail) }
        if ($FailsafeEpoch -gt 0) { $pyArgs += @("--failsafe-epoch", "$FailsafeEpoch") }
        $pubOut = Invoke-NativeQuiet { & python @pyArgs }
        if ($pubOut) { Write-Host ($pubOut -join "`n") -ForegroundColor DarkCyan }
    } catch {
        Write-Warning "[CF-WARN] Publish-Telemetry failed (non-fatal): $_"
    }
}

function Publish-MidRunCheckpoint {
    param([hashtable]$Out, [string]$ActualId, [string]$SuiteName, [string]$Note = "")
    if (-not (Test-Path $PublishPy)) { return }
    if (-not (Test-Path (Join-Path $TempDir "cf_config.json"))) { return }
    $beTmp = [System.IO.Path]::GetTempFileName()
    $dbTmp = [System.IO.Path]::GetTempFileName()
    $lgTmp = [System.IO.Path]::GetTempFileName()
    try {
        $beInv = Invoke-SsmShell -InstanceId (Get-NodeId $Out "backend") -Commands @("tail -n 12 /var/log/argus/backend_metrics.jsonl 2>/dev/null || true") -TimeoutSeconds 30
        $dbInv = Invoke-SsmShell -InstanceId (Get-NodeId $Out "db")      -Commands @("tail -n 12 /var/log/argus/db_metrics.jsonl 2>/dev/null || true") -TimeoutSeconds 30
        $lgInv = Invoke-SsmShell -InstanceId (Get-NodeId $Out "loadgen") -Commands @(
            "cat /opt/argus/deadline 2>/dev/null || echo 0",
            "echo '---TAIL---'",
            "tail -n 12 /var/log/argus/loadgen_metrics.jsonl 2>/dev/null || true"
        ) -TimeoutSeconds 30

        Write-Utf8File $beTmp $beInv.StandardOutputContent
        Write-Utf8File $dbTmp $dbInv.StandardOutputContent

        $lgParts = ($lgInv.StandardOutputContent -replace "`r", "") -split "---TAIL---", 2
        $fsEp = 0
        if ($lgParts.Count -ge 1) { [void][int]::TryParse($lgParts[0].Trim(), [ref]$fsEp) }
        $lgBody = if ($lgParts.Count -ge 2) { $lgParts[1] } else { "" }
        Write-Utf8File $lgTmp $lgBody

        Publish-Telemetry -EventKind "checkpoint" -TestId $ActualId -SuiteName $SuiteName -Note $Note `
            -BeTail $beTmp -DbTail $dbTmp -LgTail $lgTmp -FailsafeEpoch $fsEp
    } catch {
        Write-Warning "[CF-WARN] Mid-run checkpoint failed (non-fatal): $_"
    } finally {
        Remove-Item $beTmp, $dbTmp, $lgTmp -Force -ErrorAction SilentlyContinue
    }
}

function Collect-Artifacts([hashtable]$Out) {
    $bucket = $Out["ArtifactBucketName"]
    if (-not $bucket) { return }
    Write-Host "[COLLECT] Syncing s3://$bucket/soak/tenancy/ -> $TempDir (excluding k6.csv.gz)..." -ForegroundColor Cyan
    aws s3 cp "s3://$bucket/soak/tenancy/" $TempDir --recursive --exclude "k6.csv.gz" --exclude "*/k6.csv.gz" --region $Region --profile $Profile --quiet
}

function Remove-TenancyStack {
    Write-Host "`n[TEARDOWN] Cleaning up AWS resources for stack '$StackName'..." -ForegroundColor Yellow
    $bucket = ""
    try {
        $outputs = Get-StackOutputs
        Collect-Artifacts $outputs
        $bucket = $outputs["ArtifactBucketName"]
    } catch {
        Write-Warning "Could not fetch outputs before delete: $_"
    }
    if ($bucket) {
        while ($true) {
            $versRaw = Invoke-NativeQuiet { aws s3api list-object-versions --bucket $bucket --max-items 900 --region $Region --profile $Profile --output json }
            if ($LASTEXITCODE -ne 0 -or -not $versRaw) { break }
            $vers = ($versRaw -join "`n") | ConvertFrom-Json
            $objs = @()
            if ($vers.Versions) { foreach ($v in $vers.Versions) { $objs += @{ Key = $v.Key; VersionId = $v.VersionId } } }
            if ($vers.DeleteMarkers) { foreach ($m in $vers.DeleteMarkers) { $objs += @{ Key = $m.Key; VersionId = $m.VersionId } } }
            if ($objs.Count -eq 0) { break }
            $tmpDel = [System.IO.Path]::GetTempFileName()
            try {
                Write-Utf8File $tmpDel (@{ Objects = $objs; Quiet = $true } | ConvertTo-Json -Depth 4 -Compress)
                aws s3api delete-objects --bucket $bucket --region $Region --profile $Profile --delete "file://$tmpDel" | Out-Null
            } finally {
                Remove-Item $tmpDel -Force -ErrorAction SilentlyContinue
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
        aws ec2 describe-volumes --region $Region --profile $Profile --query "Volumes[*].VolumeId" --output text
    }
    Write-Host "Post-teardown audit -> NonTerminatedEC2='$($remInst -join ',')' | RemainingEBS='$($remVol -join ',')'" -ForegroundColor Green
    Publish-Telemetry -EventKind "teardown" -Note "Teardown complete; NonTerminatedEC2=$($remInst -join ','); RemainingEBS=$($remVol -join ',')"
}

function Set-GoProfile([hashtable]$Out, [string]$Prof, [string]$Img) {
    $st = Load-State
    Write-Host "[PROFILE] Switching Go backend -> profile=$Prof image=$Img..." -ForegroundColor Cyan
    $res = Invoke-Remote -Out $Out -Node backend -Script "go_run.sh" -ScriptArgs @($Prof, $Img, $Out["DbPrivateIp"], $Out["ArtifactBucketName"]) -TimeoutSeconds 300
    Write-Host $res
    $st.current_profile = $Prof
    $st.current_image = $Img
    Save-State $st
}

function Extend-AllFailsafes([hashtable]$Out, [double]$Hrs) {
    foreach ($n in @("db", "backend", "loadgen")) {
        $dl = Invoke-Remote -Out $Out -Node $n -Script "extend_failsafe.sh" -ScriptArgs @("$Hrs") -TimeoutSeconds 60
        Write-Host "[FAILSAFE] $n deadline=$dl (+${Hrs}h)" -ForegroundColor DarkGray
    }
}

function Invoke-TenancyTest {
    param([hashtable]$Out, [string]$EntryId, [string]$ActualId = "", [int]$NOverride = 0, [int]$Attempt = 1)
    if (-not $ActualId) { $ActualId = $EntryId }
    $bucket = $Out["ArtifactBucketName"]
    $dbIp = $Out["DbPrivateIp"]
    $beIp = $Out["BackendPrivateIp"]
    $lgId = $Out["LoadGenInstanceId"]
    $runId = "$ActualId-" + (Get-Date).ToUniversalTime().ToString("yyyyMMddHHmmss")
    $testLocal = Join-Path $TempDir $ActualId
    if ($Attempt -gt 1) {
        Remove-Item $testLocal -Recurse -Force -ErrorAction SilentlyContinue
        $null = Invoke-NativeQuiet { aws s3 rm "s3://$bucket/soak/tenancy/$ActualId/" --recursive --region $Region --profile $Profile --quiet }
    }
    New-Item -ItemType Directory -Force -Path $testLocal | Out-Null

    # Resolve manifest + env via gen_matrix.py
    $pyArgs = @($GenMatrixPy, "--resolve-entry", $EntryId, "--new-id", $ActualId, "--state", $StatePath,
                "--target-url", "http://${beIp}:9001", "--run-id", $runId, "--out-dir", $testLocal)
    if ($NOverride -gt 0) { $pyArgs += @("--n-override", "$NOverride") }
    & python @pyArgs | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Failed to resolve test entry $EntryId -> $ActualId" }
    $manifest = Get-Content -Raw -Encoding UTF8 (Join-Path $testLocal "manifest.json") | ConvertFrom-Json

    $st = Load-State
    if ($st.current_profile -ne $manifest.profile -or $st.current_image -ne $manifest.image) {
        Set-GoProfile $Out $manifest.profile $manifest.image
    }

    $startUtc = (Get-Date).ToUniversalTime().ToString("o")

    # Smoke or calibration fast paths
    if ($manifest.script -eq "smoke") {
        $smOut = Invoke-Remote -Out $Out -Node loadgen -Script "smoke_functional.sh" -ScriptArgs @($beIp) -TimeoutSeconds 180
        Write-Host $smOut
        Write-Utf8File (Join-Path $testLocal "smoke.log") $smOut
        Write-Utf8File (Join-Path $testLocal "exit_code") "0"
    } elseif ($manifest.script -eq "calibration") {
        $null = Invoke-Remote -Out $Out -Node loadgen -Script "run_calibration.sh" -ScriptArgs @($ActualId, $beIp, $bucket) -TimeoutSeconds 300
        aws s3 cp "s3://$bucket/soak/tenancy/$ActualId/" $testLocal --recursive --region $Region --profile $Profile --quiet
    } else {
        if ($manifest.reset) {
            $r1 = Invoke-SsmShell -InstanceId $lgId -Commands @("curl -fsS -X POST http://${beIp}:9001/admin/reset") -TimeoutSeconds 60
            if ($r1.Status -ne "Success") { throw "Reset failed: $($r1.StandardErrorContent)" }
            $r2 = Invoke-SsmShell -InstanceId $Out["DbInstanceId"] -Commands @("docker exec argus-postgres psql -U argus -d argus_forge -c 'CHECKPOINT;' >/dev/null") -TimeoutSeconds 120
            if ($r2.Status -ne "Success") { throw "Checkpoint failed: $($r2.StandardErrorContent)" }
            Start-Sleep -Seconds 20
        }

        aws s3 cp (Join-Path $testLocal "manifest.json") "s3://$bucket/tenancy/tests/$ActualId/manifest.json" --region $Region --profile $Profile --quiet
        aws s3 cp (Join-Path $testLocal "env") "s3://$bucket/tenancy/tests/$ActualId/env" --region $Region --profile $Profile --quiet
        $dl = Invoke-SsmShell -InstanceId $lgId -Commands @(
            "mkdir -p /opt/k6/tests/$ActualId /opt/k6/out/$ActualId",
            "aws s3 cp s3://$bucket/tenancy/tests/$ActualId/ /opt/k6/tests/$ActualId/ --recursive --quiet"
        ) -TimeoutSeconds 60
        if ($dl.Status -ne "Success") { throw "Failed to stage test files on loadgen" }

        # Arm faults if present
        foreach ($f in $manifest.faults) {
            $fNodeId = Get-NodeId $Out $f.host
            $fCmd = "rm -f /var/log/argus/faults_${ActualId}.jsonl; setsid nohup bash /opt/argus/remote/fault.sh $($f.kind) $($f.start_delay) $($f.duration) $dbIp /var/log/argus/faults_${ActualId}.jsonl >/var/log/argus/fault_${ActualId}.err 2>&1 < /dev/null &"
            $fr = Invoke-SsmShell -InstanceId $fNodeId -Commands @($fCmd) -TimeoutSeconds 60
            if ($fr.Status -ne "Success") { throw "Failed to arm fault $($f.kind) on $($f.host)" }
        }

        $preClean = if ($Attempt -gt 1) { "rm -rf /opt/k6/out/$ActualId && mkdir -p /opt/k6/out/$ActualId" } else { "rm -f /opt/k6/out/$ActualId/DONE" }
        $launch = Invoke-SsmShell -InstanceId $lgId -Commands @(
            $preClean,
            "setsid nohup bash /opt/argus/remote/run_test.sh $ActualId $($manifest.script) $bucket >/opt/k6/out/${ActualId}.runner.log 2>&1 < /dev/null &"
        ) -TimeoutSeconds 60
        if ($launch.Status -ne "Success") { throw "Failed to launch run_test.sh for $ActualId" }

        $pollEnd = (Get-Date).AddSeconds([int]$manifest.timeout_s + 900)
        $lastCheckpoint = Get-Date
        $done = $false
        while ((Get-Date) -lt $pollEnd) {
            Start-Sleep -Seconds 30
            $chk = Invoke-SsmShell -InstanceId $lgId -Commands @(
                "if [ -f /opt/k6/out/$ActualId/DONE ]; then echo DONE; else tail -n 2 /opt/k6/out/$ActualId/k6.log 2>/dev/null || echo RUNNING; fi"
            ) -TimeoutSeconds 60
            $txt = $chk.StandardOutputContent.Trim()
            Write-Host "  [$(Get-Date -Format 'HH:mm:ss')] $ActualId -> $txt" -ForegroundColor DarkGray
            if ($txt -match "(?m)^DONE$") { $done = $true; break }
            if ($TelemetryIntervalMinutes -gt 0 -and ((Get-Date) - $lastCheckpoint).TotalMinutes -ge $TelemetryIntervalMinutes) {
                Publish-MidRunCheckpoint -Out $Out -ActualId $ActualId -SuiteName "$($manifest.suite)" -Note "Mid-run checkpoint"
                $lastCheckpoint = Get-Date
            }
        }
        if (-not $done) {
            $null = Invoke-SsmShell -InstanceId $lgId -Commands @("docker rm -f k6-run >/dev/null 2>&1 || true") -TimeoutSeconds 60
            throw "Test $ActualId timed out"
        }

        # Fetch start/end epochs from LoadGen for sampler slicing
        $ep = Invoke-SsmShell -InstanceId $lgId -Commands @("cat /opt/k6/out/$ActualId/start_epoch; echo '|'; cat /opt/k6/out/$ActualId/end_epoch") -TimeoutSeconds 60
        if ($ep.Status -ne "Success") { throw "Failed fetching epochs for $ActualId ($($ep.Status)): $($ep.StandardErrorContent)" }
        $epParts = ($ep.StandardOutputContent -replace "`r","") -split "\|"
        if ($epParts.Count -lt 2 -or [string]::IsNullOrWhiteSpace($epParts[0]) -or [string]::IsNullOrWhiteSpace($epParts[1])) {
            throw "Invalid start/end epoch output for $ActualId`: '$($ep.StandardOutputContent)'"
        }
        $sEp = [double]($epParts[0].Trim()) - 30.0
        $eEp = [double]($epParts[1].Trim()) + 90.0

        # Post-test audits (audit_db sleeps 60s for drain)
        $matchFlag = if ($manifest.audit_tenant_match) { "1" } else { "0" }
        $null = Invoke-Remote -Out $Out -Node db -Script "audit_db.sh" -ScriptArgs @($ActualId, $bucket, $matchFlag) -TimeoutSeconds 300
        $null = Invoke-Remote -Out $Out -Node backend -Script "audit_go.sh" -ScriptArgs @($ActualId, $bucket) -TimeoutSeconds 120

        # Slice sampler JSONLs on all 3 nodes and upload
        foreach ($pair in @(
            @("db", "db_metrics.jsonl"),
            @("backend", "backend_metrics.jsonl"),
            @("backend", "tenant_stats.jsonl"),
            @("loadgen", "loadgen_metrics.jsonl")
        )) {
            $nid = Get-NodeId $Out $pair[0]; $fn = $pair[1]
            $sl = Invoke-SsmShell -InstanceId $nid -Commands @(
                "python3 /opt/argus/remote/slice_jsonl.py /var/log/argus/$fn /tmp/${ActualId}_${fn} $sEp $eEp",
                "aws s3 cp /tmp/${ActualId}_${fn} s3://$bucket/soak/tenancy/$ActualId/$fn --quiet && rm -f /tmp/${ActualId}_${fn}"
            ) -TimeoutSeconds 120
            if ($sl.Status -ne "Success") { Write-Warning "Slice failed for $($pair[0])/$fn" }
        }
        foreach ($f in $manifest.faults) {
            $fnid = Get-NodeId $Out $f.host
            $null = Invoke-SsmShell -InstanceId $fnid -Commands @(
                "if [ -f /var/log/argus/faults_${ActualId}.jsonl ]; then aws s3 cp /var/log/argus/faults_${ActualId}.jsonl s3://$bucket/soak/tenancy/$ActualId/faults.jsonl --quiet; fi"
            ) -TimeoutSeconds 60
        }

        aws s3 cp "s3://$bucket/soak/tenancy/$ActualId/" $testLocal --recursive --exclude "k6.csv.gz" --region $Region --profile $Profile --quiet
    }

    # Analyze and emit verdict
    $anOut = & python $AnalyzePy --test $ActualId --verdict
    if ($LASTEXITCODE -ne 0) { throw "Analyzer failed for $ActualId" }
    $vLine = ($anOut | Where-Object { $_ -like "VERDICT_JSON:*" } | Select-Object -Last 1)
    $vJson = ($vLine -replace "^VERDICT_JSON:", "")
    $vFile = Join-Path $testLocal "verdict.json"
    Write-Utf8File $vFile $vJson
    $verdict = $vJson | ConvertFrom-Json

    $k6Exit = if (Test-Path (Join-Path $testLocal "exit_code")) { [int](Get-Content -Encoding UTF8 (Join-Path $testLocal "exit_code") -Raw).Trim() } else { 0 }
    Append-Ledger ([pscustomobject]@{
        id = $ActualId; attempt = $Attempt; start_utc = $startUtc; end_utc = (Get-Date).ToUniversalTime().ToString("o")
        profile = $manifest.profile; image = $manifest.image; k6_exit = $k6Exit
        verdict = $verdict.verdict; invalid_reasons = $verdict.invalid_reasons
        failed_criteria = $verdict.failed_criteria; artifacts_dir = "temp/tenancy/$ActualId"
    })
    Write-Host "[VERDICT] $ActualId => $($verdict.verdict) | failed=$($verdict.failed_criteria -join ', ') | invalid=$($verdict.invalid_reasons -join ', ')" -ForegroundColor $(if ($verdict.verdict -eq "PASS") { "Green" } elseif ($verdict.verdict -eq "INVALID") { "Yellow" } else { "Red" })
    Publish-Telemetry -EventKind "verdict" -TestId $ActualId -SuiteName "$($manifest.suite)" -VerdictFile $vFile

    if ($verdict.hard_fail) {
        Extend-AllFailsafes $Out 2.0
        throw "HARD FAIL (isolation breach or lost write) on $ActualId! Stack preserved and failsafe extended +2h. STOP and report."
    }
    return $verdict
}

function Invoke-TestWithRetry([hashtable]$Out, [string]$EntryId, [string]$ActualId = "", [int]$NOverride = 0) {
    $v = Invoke-TenancyTest -Out $Out -EntryId $EntryId -ActualId $ActualId -NOverride $NOverride -Attempt 1
    $att = 1
    if ($v.verdict -eq "INVALID") {
        Write-Warning "$EntryId was INVALID ($($v.invalid_reasons -join '; ')); re-running once automatically..."
        $att = 2
        $v = Invoke-TenancyTest -Out $Out -EntryId $EntryId -ActualId $ActualId -NOverride $NOverride -Attempt 2
    }
    $v | Add-Member -NotePropertyName "_attempt" -NotePropertyValue $att -Force
    return $v
}

# ---- Pre-flight credential check ----
$null = Invoke-NativeQuiet { aws sts get-caller-identity --profile $Profile }
if ($LASTEXITCODE -ne 0) { throw "AWS credentials missing/expired for profile '$Profile'. Run: aws login --profile $Profile" }

switch ($Action) {
    "teardown" { Remove-TenancyStack; exit 0 }

    "status" {
        $st = Load-State
        Write-Host "Campaign State:" ($st | ConvertTo-Json -Depth 5)
        if (Test-Path $LedgerPath) {
            Write-Host "`nLast 5 ledger lines:"
            Get-Content $LedgerPath -Tail 5
        }
        exit 0
    }

    "collect" { Collect-Artifacts (Get-StackOutputs); exit 0 }

    "extend" { Extend-AllFailsafes (Get-StackOutputs) $Hours; exit 0 }

    "profile" { Set-GoProfile (Get-StackOutputs) $ServerProfile $Image; exit 0 }

    "calibrate" {
        $out = Get-StackOutputs
        $v = Invoke-TenancyTest -Out $out -EntryId "A02-1" -ActualId ("CAL-" + (Get-Date -Format "yyyyMMddHHmm"))
        $st = Load-State
        if ($st.sessions.Count -gt 0) { $st.sessions[-1] | Add-Member -NotePropertyName "c128_cal" -NotePropertyValue $v.calibration.c128_rps -Force }
        Save-State $st
        Write-Host "Session calibration c128=$($v.calibration.c128_rps) ceiling=$($v.calibration.ceiling_rps)" -ForegroundColor Green
        exit 0
    }

    "up" {
        $acct = (aws sts get-caller-identity --profile $Profile --query "Account" --output text).Trim()
        $bucketName = ""
        $existingRaw = Invoke-NativeQuiet { aws cloudformation describe-stacks --stack-name $StackName --region $Region --profile $Profile --output json }
        if ($LASTEXITCODE -eq 0 -and $existingRaw) {
            $s0 = (($existingRaw -join "`n") | ConvertFrom-Json).Stacks[0]
            foreach ($p in $s0.Parameters) { if ($p.ParameterKey -eq "ArtifactBucketName") { $bucketName = $p.ParameterValue } }
        }
        if (-not $bucketName) { $bucketName = "argus-tenancy-$acct-$Region-" + (Get-Date -Format "yyyyMMddHHmm") }

        $tpl = Join-Path $PSScriptRoot "ec2-go-spike.yaml"
        Write-Host "[UP] Deploying stack '$StackName' (DB=$DbInstanceType ${DbVolumeSizeGiB}G, BE=$BackendInstanceType, LG=$LoadGenInstanceType ${LoadGenVolumeSizeGiB}G)..." -ForegroundColor Cyan
        aws cloudformation deploy --stack-name $StackName --template-file $tpl --region $Region --profile $Profile `
            --capabilities CAPABILITY_IAM --no-fail-on-empty-changeset `
            --parameter-overrides VpcId=$VpcId SubnetId=$SubnetId DbInstanceType=$DbInstanceType `
                BackendInstanceType=$BackendInstanceType LoadGenInstanceType=$LoadGenInstanceType `
                DbVolumeSizeGiB=$DbVolumeSizeGiB LoadGenVolumeSizeGiB=$LoadGenVolumeSizeGiB `
                AmiId="/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64" `
                ArtifactBucketName=$bucketName
        if ($LASTEXITCODE -ne 0) { throw "CloudFormation deploy failed" }
        $out = Get-StackOutputs
        $bucket = $out["ArtifactBucketName"]

        # Convert remote scripts to LF into staging folder and upload
        $stage = Join-Path $env:TEMP "argus-tenancy-remote-stage"
        Remove-Item $stage -Recurse -Force -ErrorAction SilentlyContinue
        $srcRemote = Join-Path $RepoRoot "benchmarks\tenancy\remote"
        Get-ChildItem -Path $srcRemote -Recurse -File | ForEach-Object {
            $rel = $_.FullName.Substring($srcRemote.Length).TrimStart('\','/')
            $dst = Join-Path $stage $rel
            Write-Utf8File $dst (Get-Content -Raw -Encoding UTF8 $_.FullName)
        }
        Write-Utf8File (Join-Path $stage "k6\tenancy_bench.js") (Get-Content -Raw -Encoding UTF8 (Join-Path $RepoRoot "benchmarks\k6\tenancy_bench.js"))
        Write-Utf8File (Join-Path $stage "k6\orders_bench.js") (Get-Content -Raw -Encoding UTF8 (Join-Path $RepoRoot "benchmarks\k6\orders_bench.js"))
        aws s3 cp $stage "s3://$bucket/tenancy/remote/" --recursive --region $Region --profile $Profile --quiet
        Remove-Item $stage -Recurse -Force -ErrorAction SilentlyContinue

        # Upload both Docker images
        foreach ($tag in @("parity", "tenancy")) {
            $tar = Join-Path $env:TEMP "argus-go-bench-$tag.tar"; $gz = "$tar.gz"
            Remove-Item $tar, $gz -Force -ErrorAction SilentlyContinue
            docker save -o $tar "argus-go-bench:$tag"
            if ($LASTEXITCODE -ne 0) { throw "docker save argus-go-bench:$tag failed" }
            python -c "import gzip, shutil; f_in=open(r'$tar','rb'); f_out=gzip.open(r'$gz','wb',compresslevel=6); shutil.copyfileobj(f_in,f_out); f_in.close(); f_out.close()"
            aws s3 cp $gz "s3://$bucket/go/argus-go-bench-$tag.tar.gz" --region $Region --profile $Profile --quiet
            Remove-Item $tar, $gz -Force -ErrorAction SilentlyContinue
        }

        # Wait for SSM, set terminate-on-shutdown, run common_bootstrap.sh
        $bootMeta = @{}
        foreach ($role in @("db", "backend", "loadgen")) {
            $inst = Get-NodeId $out $role
            aws ec2 modify-instance-attribute --instance-id $inst --instance-initiated-shutdown-behavior terminate --region $Region --profile $Profile | Out-Null
            $online = $false
            for ($i = 0; $i -lt 48; $i++) {
                $ping = aws ssm describe-instance-information --region $Region --profile $Profile --filters "Key=InstanceIds,Values=$inst" --query "InstanceInformationList[0].PingStatus" --output text 2>$null
                if ($ping -eq "Online") { $online = $true; break }
                Start-Sleep -Seconds 5
            }
            if (-not $online) { throw "SSM agent on $role ($inst) did not come online" }
            $bootMeta[$role] = Invoke-Remote -Out $out -Node $role -Script "common_bootstrap.sh" -ScriptArgs @($role, $bucket, "$Hours") -TimeoutSeconds 300 -Sync
            Write-Host "[$role] $($bootMeta[$role])"
        }

        Write-Host "[UP] Bootstrapping DB..." -ForegroundColor Cyan
        Write-Host (Invoke-Remote -Out $out -Node db -Script "db_bootstrap.sh" -TimeoutSeconds 600)

        Write-Host "[UP] Pulling k6 on LoadGen..." -ForegroundColor Cyan
        $k6Pull = Invoke-SsmShell -InstanceId $out["LoadGenInstanceId"] -Commands @(
            "if ! docker image inspect grafana/k6:2.4.0 >/dev/null 2>&1; then docker pull grafana/k6:2.4.0 >/dev/null; fi",
            "mkdir -p /opt/k6/tests /opt/k6/out"
        ) -TimeoutSeconds 300
        if ($k6Pull.Status -ne "Success") { throw "Failed pulling k6 on LoadGen: $($k6Pull.StandardErrorContent)" }

        $st = Load-State
        $st.stack = $StackName; $st.bucket = $bucket
        $st.sessions = @($st.sessions) + @([pscustomobject]@{ start = (Get-Date).ToUniversalTime().ToString("o"); boot = $bootMeta })
        Save-State $st

        Set-GoProfile $out $ServerProfile $Image
        foreach ($role in @("db", "backend", "loadgen")) {
            $null = Invoke-Remote -Out $out -Node $role -Script "samplers.sh" -ScriptArgs @("start", $role) -TimeoutSeconds 60
        }
        Write-Host "[UP] Stack ready: DB=$($out['DbPrivateIp']) BE=$($out['BackendPrivateIp']) LG=$($out['LoadGenPrivateIp']) Bucket=$bucket" -ForegroundColor Green
        Publish-Telemetry -EventKind "session" -Note "Stack ready ($ServerProfile / $Image; failsafe +${Hours}h)"
        exit 0
    }

    "test" {
        if (-not $TestId) { throw "Specify -TestId" }
        $out = Get-StackOutputs
        $null = Invoke-TestWithRetry -Out $out -EntryId $TestId
        exit 0
    }

    "suite" {
        if ($Suite -notin @("A","B","C","D","E")) { throw "Specify -Suite A|B|C|D|E" }
        $out = Get-StackOutputs
        $matrix = Get-Content -Raw -Encoding UTF8 $MatrixPath | ConvertFrom-Json
        Publish-Telemetry -EventKind "session" -SuiteName $Suite -Note "Suite $Suite started"

        if ($Suite -eq "A") {
            Extend-AllFailsafes $out 5.5
            $v0 = Invoke-TenancyTest -Out $out -EntryId "A00"
            if ($v0.verdict -ne "PASS") { throw "A00 functional smoke FAILED! STOP." }
            $a01c = @(); $a02c = @(); $a02ceil = @()
            foreach ($i in @(1,2,3)) {
                $v1 = Invoke-TenancyTest -Out $out -EntryId "A01-$i"; $a01c += [double]$v1.calibration.c128_rps
                $v2 = Invoke-TenancyTest -Out $out -EntryId "A02-$i"; $a02c += [double]$v2.calibration.c128_rps; $a02ceil += [double]$v2.calibration.ceiling_rps
            }
            $med1 = ($a01c | Sort-Object)[1]; $med2 = ($a02c | Sort-Object)[1]; $C = ($a02ceil | Sort-Object)[1]
            $deltaPct = [math]::Abs($med2 - $med1) / $med1 * 100.0
            Write-Host "[GATE G-PARITY-1] A01_med=$([math]::Round($med1,1)) A02_med=$([math]::Round($med2,1)) delta=$([math]::Round($deltaPct,2))%" -ForegroundColor Cyan
            if ($deltaPct -gt 3.0) { throw "G-PARITY-1 FAILED (delta > 3%). STOP and investigate P0 regression." }
            $st = Load-State
            $st.C = [math]::Round($C, 1)
            $st.R_HIGH = [int]([math]::Round(($C * 0.5) / 100.0) * 100)
            $st.R_LOW = [int]([math]::Round(($C * 0.2) / 100.0) * 100)
            Save-State $st

            $v3 = Invoke-TestWithRetry -Out $out -EntryId "A03"
            if ($v3.verdict -ne "PASS") {
                Write-Warning "A03 failed G-PARITY-3; re-running once..."
                $nextAtt = if ($v3._attempt) { [int]$v3._attempt + 1 } else { 2 }
                $null = Invoke-TenancyTest -Out $out -EntryId "A03" -Attempt $nextAtt
            }
            foreach ($e in ($matrix | Where-Object { $_.suite -eq "A" -and $_.id -like "E1*" })) {
                $null = Invoke-TestWithRetry -Out $out -EntryId $e.id
            }
        } elseif ($Suite -eq "B") {
            Extend-AllFailsafes $out 5.0
            $coarse = @(40,80,120,160,200,240,280,320)
            $Npass = 0; $Nfail = $null; $failVerdict = $null
            foreach ($n in $coarse) {
                $tid = ("E2-N{0:000}" -f $n)
                $v = Invoke-TestWithRetry -Out $out -EntryId $tid
                if ($v.verdict -eq "PASS") { $Npass = $n }
                elseif ($v.verdict -eq "FAIL") { $Nfail = $n; $failVerdict = $v; break }
                else { throw "Coarse step $tid INVALID twice. Execute §13.2 contingency." }
            }
            if ($null -eq $Nfail) { throw "Capacity >= 320 tenants (8000 rps); execute §13.2 2nd loadgen contingency before continuing." }
            if ($Npass -eq 0) {
                foreach ($n in @(10,20,30)) {
                    $v = Invoke-TestWithRetry -Out $out -EntryId "E2F-TEMPLATE" -ActualId ("E2F-N{0:000}" -f $n) -NOverride $n
                    if ($v.verdict -eq "PASS") { $Npass = $n }
                    elseif ($v.verdict -eq "FAIL") { $Nfail = $n; $failVerdict = $v; break }
                    else { throw "Fine step E2F-N$('{0:000}' -f $n) INVALID twice." }
                }
            }
            while (($Nfail - $Npass) -gt 10) {
                $mid = $Npass + [int]([math]::Round(($Nfail - $Npass) / 20.0) * 10)
                if ($mid -le $Npass) { $mid = $Npass + 10 }
                if ($mid -ge $Nfail) { break }
                $v = Invoke-TestWithRetry -Out $out -EntryId "E2F-TEMPLATE" -ActualId ("E2F-N{0:000}" -f $mid) -NOverride $mid
                if ($v.verdict -eq "PASS") { $Npass = $mid }
                elseif ($v.verdict -eq "FAIL") { $Nfail = $mid; $failVerdict = $v }
                else { throw "Bisect step E2F-N$('{0:000}' -f $mid) INVALID twice." }
            }
            if ($Npass -le 0) { throw "Capacity < 10 tenants (Npass=0); cannot run confirmation." }
            $retries = 0; $vc = $null
            do {
                $vc = Invoke-TestWithRetry -Out $out -EntryId "E2C-TEMPLATE" -ActualId ("E2C-N{0:000}" -f $Npass) -NOverride $Npass
                if ($vc.verdict -eq "PASS") { break }
                elseif ($vc.verdict -eq "FAIL") { $Npass -= 10; $retries++ }
                else { throw "Confirmation step E2C-N$('{0:000}' -f $Npass) INVALID twice." }
            } while ($retries -le 2 -and $Npass -gt 0)
            if ($vc.verdict -ne "PASS") { throw "Capacity unstable after 2 confirmation retries. STOP." }
            $st = Load-State
            $st.N_CAP = $Npass; $st.R_CAP = 25 * $Npass
            $st.limiting_criterion = if ($failVerdict -and $failVerdict.failed_criteria.Count -gt 0) { $failVerdict.failed_criteria[0] } else { "unknown" }
            Save-State $st
            foreach ($tid in @("E2T-090","E2T-100","E2T-110")) {
                $null = Invoke-TestWithRetry -Out $out -EntryId $tid
            }
        } else {
            $hrs = if ($Suite -eq "C") { 5.5 } elseif ($Suite -eq "D") { 4.0 } else { 3.5 }
            Extend-AllFailsafes $out $hrs
            $errStreak = 0
            foreach ($e in ($matrix | Where-Object { $_.suite -eq $Suite -and -not $_.template })) {
                try {
                    $null = Invoke-TestWithRetry -Out $out -EntryId $e.id
                    $errStreak = 0
                } catch {
                    $errStreak++
                    Write-Warning "Error on $($e.id): $_"
                    if ($errStreak -ge 3 -or $_.Exception.Message -match "HARD FAIL") { throw }
                }
            }
        }
        Write-Host "[SUITE $Suite] Complete." -ForegroundColor Green
        exit 0
    }
}
