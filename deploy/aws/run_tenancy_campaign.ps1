param(
    [string]$Region = "ap-south-1",
    [string]$Profile = "default",
    [string]$VpcId = "vpc-REDACTED",
    [string]$SubnetId = "subnet-REDACTED",
    [string]$SutStackName = "argus-go-tenancy",
    [string]$CtrlStackName = "argus-go-tenancy-ctrl",
    [ValidateSet("m7i-flex.large")][string]$DbInstanceType = "m7i-flex.large",
    [ValidateSet("c7i-flex.large")][string]$BackendInstanceType = "c7i-flex.large",
    [ValidateSet("m7i-flex.large")][string]$LoadGenInstanceType = "m7i-flex.large",
    [ValidateSet("t3.small", "t3.micro", "t2.micro", "c7i-flex.large", "m7i-flex.large")][string]$ControllerInstanceType = "t3.small",
    [int]$DbVolumeSizeGiB = 60,
    [int]$LoadGenVolumeSizeGiB = 40,
    [string]$Suites = "A,B,C,D,E",
    [int]$TelemetryIntervalMinutes = 30,
    [double]$MaxCampaignHours = 25.0,
    [switch]$Detach,
    [switch]$FreshRun,
    [switch]$Teardown
)

$ErrorActionPreference = "Stop"

$awsBin = Join-Path $env:LOCALAPPDATA "Programs\Amazon\AWSCLIV2"
if ((Test-Path $awsBin) -and ($env:Path -notlike "*$awsBin*")) {
    $env:Path = "$awsBin;$env:Path"
}

$RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$TempDir = Join-Path $RepoRoot "temp\tenancy"
$CfConfigPath = Join-Path $TempDir "cf_config.json"
$CtrlTemplate = Join-Path $PSScriptRoot "ec2-tenancy-controller.yaml"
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

function Get-CfConfig {
    if (-not (Test-Path $CfConfigPath)) { return $null }
    return (Get-Content -Raw $CfConfigPath | ConvertFrom-Json)
}

function Get-CfFinalBundle($cfCfg) {
    if (-not $cfCfg -or -not $cfCfg.url) { return $null }
    try {
        $raw = Invoke-WebRequest -UseBasicParsing -Uri ($cfCfg.url.TrimEnd("/") + "/api/tenancy/final") -TimeoutSec 20
        return ($raw.Content | ConvertFrom-Json)
    } catch {
        return $null
    }
}

function Get-CfSummary($cfCfg) {
    if (-not $cfCfg -or -not $cfCfg.url) { return $null }
    try {
        $raw = Invoke-WebRequest -UseBasicParsing -Uri ($cfCfg.url.TrimEnd("/") + "/api/tenancy/summary") -TimeoutSec 15
        return ($raw.Content | ConvertFrom-Json)
    } catch {
        return $null
    }
}

function Save-FinalBundleLocally($bundle) {
    if (-not $bundle -or -not $bundle.ready) { return }
    Write-Host "[PULL] Saving remote results bundle to local repository..." -ForegroundColor Cyan
    if ($bundle.report_md) {
        $reportPath = Join-Path $RepoRoot "docs\TENANCY-TEST-RESULTS.md"
        Write-Utf8File $reportPath $bundle.report_md
        Write-Host "  -> docs\TENANCY-TEST-RESULTS.md" -ForegroundColor Green
    }
    $resultsDir = Join-Path $RepoRoot "benchmarks\tenancy\results"
    New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null
    if ($bundle.results_files) {
        foreach ($prop in $bundle.results_files.PSObject.Properties) {
            $dst = Join-Path $resultsDir $prop.Name
            Write-Utf8File $dst ($prop.Value | ConvertTo-Json -Depth 15)
        }
        Write-Host "  -> benchmarks\tenancy\results\*.json" -ForegroundColor Green
    }
    if ($bundle.campaign_state) {
        Write-Utf8File (Join-Path $TempDir "campaign_state.json") ($bundle.campaign_state | ConvertTo-Json -Depth 10)
    }
    if ($bundle.ledger_jsonl) {
        Write-Utf8File (Join-Path $TempDir "ledger.jsonl") $bundle.ledger_jsonl
    }
    if ($bundle.runner_log_tail) {
        Write-Utf8File (Join-Path $TempDir "remote_runner.log") $bundle.runner_log_tail
    }
    if ($bundle.verdicts) {
        foreach ($prop in $bundle.verdicts.PSObject.Properties) {
            $vd = Join-Path $TempDir $prop.Name
            New-Item -ItemType Directory -Force -Path $vd | Out-Null
            Write-Utf8File (Join-Path $vd "verdict.json") ($prop.Value | ConvertTo-Json -Depth 12)
        }
    }
    Write-Host "[PULL] Complete (status=$($bundle.status))." -ForegroundColor Green
}

function Get-StackInfo([string]$Name) {
    $raw = Invoke-NativeQuiet { aws cloudformation describe-stacks --stack-name $Name --region $Region --profile $Profile --output json }
    if ($LASTEXITCODE -ne 0 -or -not $raw) { return $null }
    $obj = ($raw -join "`n") | ConvertFrom-Json
    if (-not $obj.Stacks -or $obj.Stacks.Count -eq 0) { return $null }
    return $obj.Stacks[0]
}

function Get-OutputMap($stackObj) {
    $m = @{}
    if ($stackObj -and $stackObj.Outputs) {
        foreach ($o in $stackObj.Outputs) { $m[$o.OutputKey] = $o.OutputValue }
    }
    return $m
}

function Clear-BucketVersions([string]$Bucket) {
    if (-not $Bucket) { return }
    Write-Host "[S3] Emptying s3://$Bucket..." -ForegroundColor Yellow
    while ($true) {
        $versRaw = Invoke-NativeQuiet { aws s3api list-object-versions --bucket $Bucket --max-items 900 --region $Region --profile $Profile --output json }
        if ($LASTEXITCODE -ne 0 -or -not $versRaw) { break }
        $vers = ($versRaw -join "`n") | ConvertFrom-Json
        $objs = @()
        if ($vers.Versions) { foreach ($v in $vers.Versions) { $objs += @{ Key = $v.Key; VersionId = $v.VersionId } } }
        if ($vers.DeleteMarkers) { foreach ($m in $vers.DeleteMarkers) { $objs += @{ Key = $m.Key; VersionId = $m.VersionId } } }
        if ($objs.Count -eq 0) { break }
        $tmpDel = [System.IO.Path]::GetTempFileName()
        try {
            Write-Utf8File $tmpDel (@{ Objects = $objs; Quiet = $true } | ConvertTo-Json -Depth 4 -Compress)
            aws s3api delete-objects --bucket $Bucket --region $Region --profile $Profile --delete "file://$tmpDel" | Out-Null
        } finally {
            Remove-Item $tmpDel -Force -ErrorAction SilentlyContinue
        }
    }
}

function Remove-StackAndBucket([string]$Name, [string]$BucketOutputKey) {
    $st = Get-StackInfo $Name
    if (-not $st) { return }
    $outs = Get-OutputMap $st
    $b = $outs[$BucketOutputKey]
    if ($b) { Clear-BucketVersions $b }
    Write-Host "[CFN] Deleting stack '$Name'..." -ForegroundColor Yellow
    $null = Invoke-NativeQuiet { aws cloudformation delete-stack --stack-name $Name --region $Region --profile $Profile }
    $null = Invoke-NativeQuiet { aws cloudformation wait stack-delete-complete --stack-name $Name --region $Region --profile $Profile }
}

function Wait-And-VerifyZeroAwsResources {
    for ($i = 0; $i -lt 24; $i++) {
        $s1 = Get-StackInfo $SutStackName
        $s2 = Get-StackInfo $CtrlStackName
        if (-not $s1 -and -not $s2) { break }
        if ($s1 -and $s1.StackStatus -ne "DELETE_IN_PROGRESS") { Remove-StackAndBucket $SutStackName "ArtifactBucketName" }
        if ($s2 -and $s2.StackStatus -ne "DELETE_IN_PROGRESS") { Remove-StackAndBucket $CtrlStackName "CtrlBucketName" }
        Start-Sleep -Seconds 5
    }
    $remInst = (Invoke-NativeQuiet {
        aws ec2 describe-instances --region $Region --profile $Profile `
            --filters "Name=instance-state-name,Values=pending,running,stopping,stopped" `
            --query "Reservations[*].Instances[*].InstanceId" --output text
    }) -join ","
    $remVol = (Invoke-NativeQuiet {
        aws ec2 describe-volumes --region $Region --profile $Profile --query "Volumes[*].VolumeId" --output text
    }) -join ","
    Write-Host "[AWS-AUDIT] NonTerminatedEC2='$remInst' | RemainingEBS='$remVol'" -ForegroundColor Green
}

function Invoke-CtrlSsm([string]$InstanceId, [string[]]$Commands, [int]$TimeoutSeconds = 300) {
    $tmp = [System.IO.Path]::GetTempFileName()
    try {
        Write-Utf8File $tmp (@{ commands = $Commands } | ConvertTo-Json -Depth 5)
        $cmdId = (aws ssm send-command --region $Region --profile $Profile --instance-ids $InstanceId `
            --document-name "AWS-RunShellScript" --timeout-seconds $TimeoutSeconds `
            --parameters "file://$tmp" --query "Command.CommandId" --output text).Trim()
        $deadline = (Get-Date).AddSeconds($TimeoutSeconds + 30)
        while ((Get-Date) -lt $deadline) {
            Start-Sleep -Seconds 3
            $invRaw = Invoke-NativeQuiet {
                aws ssm get-command-invocation --region $Region --profile $Profile `
                    --command-id $cmdId --instance-id $InstanceId --output json
            }
            if ($LASTEXITCODE -eq 0 -and $invRaw) {
                $inv = ($invRaw -join "`n") | ConvertFrom-Json
                if ($inv.Status -in @("Success", "Failed", "Cancelled", "TimedOut")) { return $inv }
            }
        }
        throw "SSM command $cmdId timed out on $InstanceId"
    } finally {
        Remove-Item $tmp -Force -ErrorAction SilentlyContinue
    }
}

function Wait-CampaignCompletion($cfCfg, [string]$CtrlInstId) {
    $dashUrl = if ($cfCfg -and $cfCfg.url) { "$($cfCfg.url.TrimEnd('/'))/tenancy" } else { "(Cloudflare disabled)" }
    Write-Host "[MONITOR] Live Cloudflare dashboard: $dashUrl" -ForegroundColor Cyan
    Write-Host "[MONITOR] Safe to close this terminal or shut down your laptop; re-run .\deploy\aws\run_tenancy_campaign.ps1 anytime to re-attach or pull the final summary." -ForegroundColor Yellow

    while ($true) {
        $final = Get-CfFinalBundle $cfCfg
        if ($final -and $final.ready) {
            Save-FinalBundleLocally $final
            Wait-And-VerifyZeroAwsResources
            if ($final.status -eq "COMPLETED") { exit 0 } else { exit 1 }
        }

        $ctrlInfo = Get-StackInfo $CtrlStackName
        $summary = Get-CfSummary $cfCfg
        $ts = Get-Date -Format "HH:mm:ss"
        if ($summary -and $summary.latest) {
            $lt = $summary.latest
            $activeId = if ($lt.active) { "$($lt.active.suite)/$($lt.active.test_id)" } else { "idle" }
            $vcnt = if ($lt.verdicts) { ($lt.verdicts.PSObject.Properties | Measure-Object).Count } else { 0 }
            Write-Host "  [$ts] CF status=$($lt.status) active=$activeId verdicts=$vcnt updated=$($lt.updated_at)" -ForegroundColor DarkCyan
        } else {
            Write-Host "  [$ts] Controller stack status=$(if ($ctrlInfo) { $ctrlInfo.StackStatus } else { 'GONE' })" -ForegroundColor DarkGray
        }

        if (-not $ctrlInfo) {
            Start-Sleep -Seconds 5
            $final2 = Get-CfFinalBundle $cfCfg
            if ($final2 -and $final2.ready) {
                Save-FinalBundleLocally $final2
                Wait-And-VerifyZeroAwsResources
                if ($final2.status -eq "COMPLETED") { exit 0 } else { exit 1 }
            }
            Write-Warning "Controller stack disappeared before final_bundle became ready; auditing remaining AWS resources..."
            Wait-And-VerifyZeroAwsResources
            exit 1
        }
        Start-Sleep -Seconds 60
    }
}

# ---- Pre-flight AWS credentials & CF config ----
$null = Invoke-NativeQuiet { aws sts get-caller-identity --profile $Profile }
if ($LASTEXITCODE -ne 0) { throw "AWS credentials missing or expired for profile '$Profile'. Run: aws login --profile $Profile" }

$cfCfg = Get-CfConfig
if (-not $cfCfg) {
    throw "Missing $CfConfigPath! Cloudflare endpoint config is required for laptop-shutdown-resilient delivery."
}

if ($Teardown) {
    $final = Get-CfFinalBundle $cfCfg
    if ($final -and $final.ready) { Save-FinalBundleLocally $final }
    Remove-StackAndBucket $SutStackName "ArtifactBucketName"
    Remove-StackAndBucket $CtrlStackName "CtrlBucketName"
    Wait-And-VerifyZeroAwsResources
    exit 0
}

# Check if already completed in Cloudflare (unless -FreshRun)
if (-not $FreshRun) {
    $existingFinal = Get-CfFinalBundle $cfCfg
    if ($existingFinal -and $existingFinal.ready) {
        if ($existingFinal.status -eq "COMPLETED") {
            Write-Host "[FOUND] Completed campaign bundle ready in Cloudflare KV ($($existingFinal.ts_utc))." -ForegroundColor Green
            Save-FinalBundleLocally $existingFinal
            Wait-And-VerifyZeroAwsResources
            exit 0
        } else {
            Write-Warning "Previous campaign ended with status=$($existingFinal.status) ($($existingFinal.ts_utc)). Saving partial bundle; pass -FreshRun to start a clean full campaign."
            Save-FinalBundleLocally $existingFinal
            Wait-And-VerifyZeroAwsResources
            exit 1
        }
    }
}

# Check if controller stack is already running -> attach instead of spawning duplicate
$existingCtrl = Get-StackInfo $CtrlStackName
if ($existingCtrl) {
    $outs = Get-OutputMap $existingCtrl
    Write-Host "[ATTACH] Controller stack '$CtrlStackName' already exists ($($existingCtrl.StackStatus))." -ForegroundColor Cyan
    if ($Detach) {
        Write-Host "Live URL: $($cfCfg.url.TrimEnd('/'))/tenancy" -ForegroundColor Green
        exit 0
    }
    Wait-CampaignCompletion $cfCfg $outs["CtrlInstanceId"]
}

$existingSut = Get-StackInfo $SutStackName
if ($existingSut) {
    throw "Stack '$SutStackName' already exists in $Region ($($existingSut.StackStatus)). Run with -Teardown first before launching an autonomous campaign."
}

# ---- Parity lock & quota preflight ----
Write-Host "[PREFLIGHT] Verifying c7/m7 parity instance types and Docker images..." -ForegroundColor Cyan
Write-Host "  SUT/LoadGen Parity: DB=$DbInstanceType (2 vCPU), Backend=$BackendInstanceType (2 vCPU), LoadGen=$LoadGenInstanceType (2 vCPU)" -ForegroundColor Gray
Write-Host "  Controller Node   : $ControllerInstanceType (orchestration only)" -ForegroundColor Gray

# Clear any previous Cloudflare KV campaign bundle/telemetry before starting a new run
$publishPy = Join-Path $RepoRoot "benchmarks\tenancy\publish_summary.py"
if (Test-Path $publishPy) {
    $resetOut = Invoke-NativeQuiet { & python $publishPy --event reset }
    if ($resetOut) { Write-Host ($resetOut -join "`n") -ForegroundColor DarkCyan }
}

foreach ($tag in @("parity", "tenancy")) {
    $null = Invoke-NativeQuiet { docker image inspect "argus-go-bench:$tag" }
    if ($LASTEXITCODE -ne 0) {
        throw "Docker image 'argus-go-bench:$tag' not found locally. Build both parity and tenancy images first."
    }
}

$acct = (aws sts get-caller-identity --profile $Profile --query "Account" --output text).Trim()
$ctrlBucket = "argus-tenancy-ctrl-$acct-$Region-" + (Get-Date -Format "yyyyMMddHHmmss")

Write-Host "[LAUNCH] Deploying controller stack '$CtrlStackName'..." -ForegroundColor Cyan
aws cloudformation deploy --stack-name $CtrlStackName --template-file $CtrlTemplate --region $Region --profile $Profile `
    --capabilities CAPABILITY_IAM --no-fail-on-empty-changeset `
    --parameter-overrides VpcId=$VpcId SubnetId=$SubnetId ControllerInstanceType=$ControllerInstanceType `
        AmiId="/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64" `
        CtrlBucketName=$ctrlBucket
if ($LASTEXITCODE -ne 0) { throw "Controller CloudFormation deploy failed." }

$ctrlStack = Get-StackInfo $CtrlStackName
$ctrlOuts = Get-OutputMap $ctrlStack
$ctrlInstId = $ctrlOuts["CtrlInstanceId"]
$ctrlBucketActual = $ctrlOuts["CtrlBucketName"]

Write-Host "[LAUNCH] Staging controller bundle and prebuilt Go images to s3://$ctrlBucketActual/..." -ForegroundColor Cyan
$stage = Join-Path $env:TEMP "argus-tenancy-ctrl-stage"
Remove-Item $stage -Recurse -Force -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force -Path $stage | Out-Null

$copyPaths = @(
    "benchmarks\tenancy\gen_matrix.py",
    "benchmarks\tenancy\test_matrix.json",
    "benchmarks\tenancy\slo.json",
    "benchmarks\tenancy\analyze_tenancy.py",
    "benchmarks\tenancy\publish_summary.py",
    "benchmarks\tenancy\remote_campaign_runner.py",
    "benchmarks\k6\tenancy_bench.js",
    "benchmarks\k6\orders_bench.js",
    "deploy\aws\ec2-go-spike.yaml",
    "temp\tenancy\cf_config.json"
)
foreach ($rel in $copyPaths) {
    $src = Join-Path $RepoRoot $rel
    $dst = Join-Path $stage $rel
    Write-Utf8File $dst (Get-Content -Raw -Encoding UTF8 $src)
}
$srcRemote = Join-Path $RepoRoot "benchmarks\tenancy\remote"
Get-ChildItem -Path $srcRemote -Recurse -File | ForEach-Object {
    $sub = $_.FullName.Substring($srcRemote.Length).TrimStart('\', '/')
    $dst = Join-Path $stage ("benchmarks\tenancy\remote\" + $sub)
    Write-Utf8File $dst (Get-Content -Raw -Encoding UTF8 $_.FullName)
}
aws s3 cp $stage "s3://$ctrlBucketActual/ctrl/repo/" --recursive --region $Region --profile $Profile --quiet
Remove-Item $stage -Recurse -Force -ErrorAction SilentlyContinue

foreach ($tag in @("parity", "tenancy")) {
    $tar = Join-Path $env:TEMP "argus-go-bench-$tag.tar"; $gz = "$tar.gz"
    Remove-Item $tar, $gz -Force -ErrorAction SilentlyContinue
    docker save -o $tar "argus-go-bench:$tag"
    if ($LASTEXITCODE -ne 0) { throw "docker save argus-go-bench:$tag failed" }
    python -c "import gzip, shutil; f_in=open(r'$tar','rb'); f_out=gzip.open(r'$gz','wb',compresslevel=6); shutil.copyfileobj(f_in,f_out); f_in.close(); f_out.close()"
    aws s3 cp $gz "s3://$ctrlBucketActual/go/argus-go-bench-$tag.tar.gz" --region $Region --profile $Profile --quiet
    Remove-Item $tar, $gz -Force -ErrorAction SilentlyContinue
}

Write-Host "[LAUNCH] Waiting for SSM agent on controller $ctrlInstId..." -ForegroundColor Cyan
$online = $false
for ($i = 0; $i -lt 48; $i++) {
    $ping = Invoke-NativeQuiet {
        aws ssm describe-instance-information --region $Region --profile $Profile `
            --filters "Key=InstanceIds,Values=$ctrlInstId" --query "InstanceInformationList[0].PingStatus" --output text
    }
    if ($ping -eq "Online") { $online = $true; break }
    Start-Sleep -Seconds 5
}
if (-not $online) {
    Remove-StackAndBucket $CtrlStackName "CtrlBucketName"
    throw "Controller SSM agent did not come online."
}

$runnerCmd = "python3 /opt/argus-ctrl/benchmarks/tenancy/remote_campaign_runner.py" +
    " --region $Region --stack-name $SutStackName --ctrl-stack-name $CtrlStackName" +
    " --ctrl-bucket $ctrlBucketActual --vpc-id $VpcId --subnet-id $SubnetId" +
    " --db-volume-gib $DbVolumeSizeGiB --loadgen-volume-gib $LoadGenVolumeSizeGiB" +
    " --suites $Suites --telemetry-interval-min $TelemetryIntervalMinutes --max-campaign-hours $MaxCampaignHours"

$startInv = Invoke-CtrlSsm -InstanceId $ctrlInstId -Commands @(
    "mkdir -p /opt/argus-ctrl/temp/tenancy /opt/argus-ctrl/docs /opt/argus-ctrl/benchmarks/tenancy/results",
    "aws s3 cp s3://$ctrlBucketActual/ctrl/repo/ /opt/argus-ctrl/ --recursive --quiet",
    "find /opt/argus-ctrl -type f \( -name '*.sh' -o -name '*.py' -o -name '*.sql' -o -name '*.env' -o -name '*.js' \) -exec sed -i 's/\r$//' {} +",
    "chmod +x /opt/argus-ctrl/benchmarks/tenancy/remote_campaign_runner.py",
    "systemctl reset-failed argus-tenancy-runner 2>/dev/null || true",
    "systemd-run --unit=argus-tenancy-runner --working-directory=/opt/argus-ctrl /bin/bash -c `"exec $runnerCmd >/opt/argus-ctrl/runner.log 2>&1`"",
    "sleep 2",
    "pgrep -af remote_campaign_runner.py"
) -TimeoutSeconds 180

if ($startInv.Status -ne "Success") {
    throw "Failed starting autonomous controller runner: $($startInv.StandardErrorContent)"
}
Write-Host "[STARTED] Remote autonomous runner PID:" -ForegroundColor Green
Write-Host $startInv.StandardOutputContent.Trim()

if ($Detach) {
    Write-Host "Detached cleanly. Monitor live progress at $($cfCfg.url.TrimEnd('/'))/tenancy and re-run .\deploy\aws\run_tenancy_campaign.ps1 when finished to pull results." -ForegroundColor Cyan
    exit 0
}

Wait-CampaignCompletion $cfCfg $ctrlInstId
