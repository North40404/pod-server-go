# P1 Batch 3 - 500 SSE connection load test entry (Windows).
#
# This script only writes under tmp/loadtest/<timestamp>/ (temporary dataDir + logs + results)
# and never touches the production data directory:
#   1. build the Go load test tool (stdlib only) with absolute Go toolchain + workspace caches
#   2. seed N test accounts/devices/tokens/agents/dm_agent conversations into a TEMP dataDir
#   3. start the existing pod-server.exe on a free loopback port with that temp dataDir
#   4. sample the server process (WorkingSet/CPU/Handles) at 500 ms while the load runs
#   5. stop server, collect SQLite sizes, write summary.json + summary.md
#   6. delete the temp dataDir unless -KeepData is given
#
# NOTE: this file is intentionally ASCII-only. Windows PowerShell 5.1 parses .ps1 files
# without a BOM as ANSI, so non-ASCII comments/strings can break parsing.
#
# Examples:
#   .\run.ps1 -Connections 200 -DurationSec 30                       # quick smoke
#   .\run.ps1 -Connections 500 -DurationSec 60 -RatePerConn 1.0      # 500 conn benchmark
#   .\run.ps1 -Connections 500 -DurationSec 60 -KeepData             # keep temp dataDir for debug

[CmdletBinding()]
param(
    [int]$Connections = 500,
    [int]$DurationSec = 60,
    [double]$RatePerConn = 1.0,
    [int]$WarmupSec = 5,
    [int]$ConnectConcurrency = 50,
    [int]$Accounts = 0,                 # 0 => seed exactly -Connections accounts
    [string]$ServerExe = '',
    [string]$GoRoot = 'D:\codework\toolchains\go',
    [string]$OutDir = '',
    [switch]$SkipBuild,
    [switch]$KeepData,
    [switch]$Trace,
    [switch]$LegacyMsgId
)

$ErrorActionPreference = 'Stop'
$script:StartedAt = Get-Date
$script:ServerProcess = $null

# Safety net: on any terminating error, stop the pod-server child we started (never leave it running)
# and exit non-zero. The temp dataDir is left in place for diagnosis (tmp/ only).
trap {
    $message = $_.Exception.Message
    Write-Host "[loadtest] ERROR: $message"
    if ($script:ServerProcess) {
        try {
            if (-not $script:ServerProcess.HasExited) {
                Stop-Process -Id $script:ServerProcess.Id -Force -ErrorAction SilentlyContinue
            }
        }
        catch { }
    }
    exit 1
}

# ---------------------------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------------------------
$LoadtestDir = $PSScriptRoot                                              # ...\pod-server-go\scripts\loadtest
$ServerRoot = Split-Path -Parent (Split-Path -Parent $LoadtestDir)        # ...\pod-server-go
$ProjectDev = Split-Path -Parent $ServerRoot                              # ...\project-dev
$WorkspaceRoot = Split-Path -Parent $ProjectDev                           # ...\work_workspace

if (-not $OutDir) {
    $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
    $OutDir = Join-Path $WorkspaceRoot (Join-Path 'tmp\loadtest' $stamp)
}
$OutDir = [System.IO.Path]::GetFullPath($OutDir)
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

$DataDir = Join-Path $OutDir 'data'
$SeedPath = Join-Path $OutDir 'seed.json'
$ResultPath = Join-Path $OutDir 'result.json'
$SummaryJson = Join-Path $OutDir 'summary.json'
$SummaryMd = Join-Path $OutDir 'summary.md'
$ToolExe = Join-Path $OutDir 'loadtest.exe'
$ServerOutLog = Join-Path $OutDir 'server.out.log'
$ServerErrLog = Join-Path $OutDir 'server.err.log'
$LoadOutLog = Join-Path $OutDir 'loadtest.out.log'
$LoadErrLog = Join-Path $OutDir 'loadtest.err.log'
$SamplesCsv = Join-Path $OutDir 'server-samples.csv'

if ($Accounts -le 0) { $Accounts = $Connections }
if ($Accounts -lt $Connections) {
    throw "-Accounts ($Accounts) must be >= -Connections ($Connections)"
}
if (-not $ServerExe) {
    $ServerExe = Join-Path $ServerRoot 'builds\v0.2.0-p1-batch2\pod-server.exe'
}
if (-not (Test-Path -LiteralPath $ServerExe)) { throw "server exe not found: $ServerExe" }
$ServerExe = [System.IO.Path]::GetFullPath($ServerExe)

$pathChecks = @($OutDir, $ServerExe, $WorkspaceRoot)
foreach ($p in $pathChecks) {
    if ($p -match '\s') { throw "path with spaces is not supported by this script: $p" }
}

$GoExe = Join-Path $GoRoot 'bin\go.exe'
if (-not (Test-Path -LiteralPath $GoExe)) { throw "go.exe not found: $GoExe" }
if (-not (Test-Path -LiteralPath (Join-Path $ServerRoot 'go.mod'))) { throw "go.mod not found under $ServerRoot" }

Write-Host "[loadtest] workspace = $WorkspaceRoot"
Write-Host "[loadtest] outDir    = $OutDir"
Write-Host "[loadtest] server    = $ServerExe"

# ---------------------------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------------------------
function Get-FreePort {
    $listener = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, 0)
    $listener.Start()
    try {
        $endpoint = [System.Net.IPEndPoint]$listener.LocalEndpoint
        return $endpoint.Port
    }
    finally {
        $listener.Stop()
    }
}

function Get-FileSizeBytes {
    param([string]$Path)
    if (Test-Path -LiteralPath $Path) {
        return (Get-Item -LiteralPath $Path).Length
    }
    return [int64]0
}

function Get-Median {
    param([double[]]$Values)
    if (-not $Values -or $Values.Count -eq 0) { return 0 }
    $sorted = @($Values | Sort-Object)
    $mid = [int]($sorted.Count / 2)
    if ($sorted.Count % 2 -eq 1) { return $sorted[$mid] }
    return ($sorted[$mid - 1] + $sorted[$mid]) / 2.0
}

function Get-Mean {
    param([double[]]$Values)
    if (-not $Values -or $Values.Count -eq 0) { return 0 }
    $sum = 0.0
    foreach ($v in $Values) { $sum += $v }
    return $sum / $Values.Count
}

function Round2 {
    param([double]$Value)
    return [math]::Round($Value, 2)
}

# ---------------------------------------------------------------------------------------------
# 1) Build the load test tool (stdlib only; offline module cache)
# ---------------------------------------------------------------------------------------------
if (-not $SkipBuild) {
    $cacheRoot = Join-Path $WorkspaceRoot 'tmp\build-cache\go'
    $env:GOPATH = Join-Path $cacheRoot 'gopath'
    $env:GOCACHE = Join-Path $cacheRoot 'gocache'
    $env:GOTMPDIR = Join-Path $cacheRoot 'gobuild'
    $env:GOMODCACHE = Join-Path $env:GOPATH 'pkg\mod'
    $env:GOTOOLCHAIN = 'local'
    $env:GOPROXY = 'off'
    $env:GOFLAGS = '-mod=mod'
    New-Item -ItemType Directory -Force -Path $env:GOTMPDIR | Out-Null
    Write-Host '[loadtest] building loadtest tool ...'
    Push-Location $ServerRoot
    try {
        & $GoExe fmt ./scripts/loadtest | Out-Null
        & $GoExe vet ./scripts/loadtest
        if ($LASTEXITCODE -ne 0) { throw "go vet ./scripts/loadtest failed with exit code $LASTEXITCODE" }
        & $GoExe build -o $ToolExe ./scripts/loadtest
        if ($LASTEXITCODE -ne 0) { throw "go build ./scripts/loadtest failed with exit code $LASTEXITCODE" }
    }
    finally {
        Pop-Location
    }
}
else {
    if (-not (Test-Path -LiteralPath $ToolExe)) {
        throw "-SkipBuild given but $ToolExe does not exist"
    }
}
$ToolBuild = Get-Item -LiteralPath $ToolExe
$goVersion = (& $GoExe version) -join ' '

# ---------------------------------------------------------------------------------------------
# 2) Seed the temporary dataDir (accounts/devices/tokens/agents/dm_agent conversations)
# ---------------------------------------------------------------------------------------------
if (Test-Path -LiteralPath $DataDir) { Remove-Item -Recurse -Force -LiteralPath $DataDir }
New-Item -ItemType Directory -Force -Path $DataDir | Out-Null

Write-Host "[loadtest] seeding $Accounts accounts into temp dataDir ..."
$seedOutput = & $ToolExe seed -data-dir $DataDir -accounts $Accounts -out $SeedPath 2>&1
$seedExit = $LASTEXITCODE
Write-Host ($seedOutput -join "`n")
if ($seedExit -ne 0) { throw "seed failed with exit code $seedExit" }
if (-not (Test-Path -LiteralPath $SeedPath)) { throw "seed.json not produced: $SeedPath" }

$dbPath = Join-Path $DataDir 'pod-server.sqlite'
$walPath = $dbPath + '-wal'
$seedDbBytes = Get-FileSizeBytes $dbPath
$seedWalBytes = Get-FileSizeBytes $walPath

# ---------------------------------------------------------------------------------------------
# 3) Start pod-server on a free loopback port with the temp dataDir
# ---------------------------------------------------------------------------------------------
$port = Get-FreePort
$baseUrl = "http://127.0.0.1:$port"
$env:POD_SERVER_LOG_LEVEL = 'warn'
$env:POD_SERVER_LOG_FORMAT = 'text'
Write-Host "[loadtest] starting pod-server on $baseUrl (pid logged below) ..."
$serverProc = Start-Process -FilePath $ServerExe `
    -ArgumentList @('-data-dir', $DataDir, '-port', "$port") `
    -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput $ServerOutLog -RedirectStandardError $ServerErrLog
$serverPid = $serverProc.Id
$script:ServerProcess = $serverProc
Write-Host "[loadtest] pod-server pid = $serverPid"

$ready = $false
$readyzBody = $null
for ($attempt = 0; $attempt -lt 120; $attempt++) {
    Start-Sleep -Milliseconds 500
    if ($serverProc.HasExited) { break }
    try {
        $probe = Invoke-WebRequest -Uri "$baseUrl/readyz" -UseBasicParsing -TimeoutSec 2
        if ($probe.StatusCode -eq 200) {
            $ready = $true
            $readyzBody = $probe.Content
            break
        }
    }
    catch { }
}
if (-not $ready) {
    $tail = ''
    if (Test-Path -LiteralPath $ServerErrLog) { $tail = (Get-Content -LiteralPath $ServerErrLog -Tail 30) -join "`n" }
    Stop-Process -Id $serverPid -Force -ErrorAction SilentlyContinue
    throw "pod-server did not become ready on $baseUrl. stderr tail:`n$tail"
}
Write-Host "[loadtest] pod-server ready (readyz 200)"

$infoBody = $null
try {
    $infoResponse = Invoke-WebRequest -Uri "$baseUrl/info" -UseBasicParsing -TimeoutSec 5
    $infoBody = $infoResponse.Content
    Set-Content -LiteralPath (Join-Path $OutDir 'server-info.json') -Value $infoBody -Encoding UTF8
}
catch { }

# Idle baseline samples (before load) for comparison with the load window.
$baselineSamples = New-Object System.Collections.ArrayList
for ($i = 0; $i -lt 6; $i++) {
    try {
        $p = Get-Process -Id $serverPid -ErrorAction Stop
        [void]$baselineSamples.Add([pscustomobject]@{
            at            = (Get-Date).ToUniversalTime()
            workingSetMB  = [math]::Round($p.WorkingSet64 / 1MB, 2)
            privateMB     = [math]::Round($p.PrivateMemorySize64 / 1MB, 2)
            cpuSec        = $p.CPU
            handles       = $p.HandleCount
            threads       = $p.Threads.Count
        })
    }
    catch { break }
    Start-Sleep -Milliseconds 500
}

# ---------------------------------------------------------------------------------------------
# 4) Run the load test while sampling server process metrics
# ---------------------------------------------------------------------------------------------
$loadMaxWaitMs = [int](($WarmupSec + $DurationSec + 180) * 1000)
$loadArgs = @('run', '-seed', $SeedPath, '-base-url', $baseUrl,
    '-connections', "$Connections", '-duration', "$DurationSec",
    '-rate', "$RatePerConn", '-warmup', "$WarmupSec",
    '-connect-concurrency', "$ConnectConcurrency", '-out', $ResultPath)
if ($Trace) {
    $TracePath = Join-Path $OutDir 'trace.jsonl'
    $loadArgs += @('-trace', $TracePath)
}
if ($LegacyMsgId) {
    # Only for reproducing the old P1 tail-latency artifact; never use for acceptance runs.
    Write-Host '[loadtest] WARNING: -LegacyMsgId enabled (reproduces the old ~1s tail-latency artifact)'
    $loadArgs += @('-legacy-msg-id')
}

Write-Host ("[loadtest] start load: connections=$Connections duration=${DurationSec}s ratePerConn=$RatePerConn warmup=${WarmupSec}s")
$loadStart = Get-Date
# NOTE: use System.Diagnostics.Process directly instead of Start-Process -PassThru: in some
# hosts the Start-Process returned object cannot read ExitCode, while .NET Process can.
$loadPsi = New-Object System.Diagnostics.ProcessStartInfo
$loadPsi.FileName = $ToolExe
$loadPsi.Arguments = ($loadArgs -join ' ')
$loadPsi.UseShellExecute = $false
$loadPsi.RedirectStandardOutput = $true
$loadPsi.RedirectStandardError = $true
$loadPsi.CreateNoWindow = $true
$loadPsi.WorkingDirectory = $ServerRoot
$loadProc = New-Object System.Diagnostics.Process
$loadProc.StartInfo = $loadPsi
[void]$loadProc.Start()

$samples = New-Object System.Collections.ArrayList
$sampleIntervalMs = 500
$deadline = (Get-Date).AddMilliseconds($loadMaxWaitMs)
$timedOut = $false
while (-not $loadProc.HasExited) {
    try {
        $p = Get-Process -Id $serverPid -ErrorAction Stop
        [void]$samples.Add([pscustomobject]@{
            at           = (Get-Date).ToUniversalTime()
            workingSetMB = [math]::Round($p.WorkingSet64 / 1MB, 2)
            privateMB    = [math]::Round($p.PrivateMemorySize64 / 1MB, 2)
            cpuSec       = $p.CPU
            handles      = $p.HandleCount
            threads      = $p.Threads.Count
        })
    }
    catch { break }
    if ((Get-Date) -gt $deadline) { $timedOut = $true; break }
    Start-Sleep -Milliseconds $sampleIntervalMs
}
if ($timedOut) {
    try { $loadProc.Kill() } catch { }
}
$loadStdout = ''
$loadStderr = ''
try {
    $loadStdout = $loadProc.StandardOutput.ReadToEnd()
    $loadStderr = $loadProc.StandardError.ReadToEnd()
    $loadProc.WaitForExit()
}
catch { }
Set-Content -LiteralPath $LoadOutLog -Value $loadStdout -Encoding UTF8
Set-Content -LiteralPath $LoadErrLog -Value $loadStderr -Encoding UTF8
$loadExit = $loadProc.ExitCode
$loadEnd = Get-Date
if ($timedOut) { throw "load test did not finish within $loadMaxWaitMs ms (server or client hung)" }
if ($null -ne $loadExit -and $loadExit -ne 0) {
    throw "loadtest run failed with exit code $loadExit. stderr tail:`n$loadStderr"
}
if (-not (Test-Path -LiteralPath $ResultPath)) { throw "result.json not produced: $ResultPath" }

$samplesCsvRows = $samples | Select-Object at, workingSetMB, privateMB, cpuSec, handles, threads
if ($samples.Count -gt 0) {
    $samplesCsvRows | Export-Csv -NoTypeInformation -LiteralPath $SamplesCsv
}
$result = Get-Content -LiteralPath $ResultPath -Raw | ConvertFrom-Json

# Health probes while the server is still running (after the load window).
$postReadyzOk = $false
$postInfoBody = $null
try {
    $probe = Invoke-WebRequest -Uri "$baseUrl/readyz" -UseBasicParsing -TimeoutSec 5
    $postReadyzOk = ($probe.StatusCode -eq 200)
    $postReadyzBody = $probe.Content
}
catch { $postReadyzBody = $null }
try {
    $probeInfo = Invoke-WebRequest -Uri "$baseUrl/info" -UseBasicParsing -TimeoutSec 5
    $postInfoBody = $probeInfo.Content
    Set-Content -LiteralPath (Join-Path $OutDir 'server-info-after.json') -Value $postInfoBody -Encoding UTF8
}
catch { }

$loadDbBytes = Get-FileSizeBytes $dbPath
$loadWalBytes = Get-FileSizeBytes $walPath

# ---------------------------------------------------------------------------------------------
# 5) Stop the server and collect final sizes (WAL checkpoint on clean-ish shutdown)
# ---------------------------------------------------------------------------------------------
Write-Host '[loadtest] stopping pod-server ...'
Stop-Process -Id $serverPid -Force -ErrorAction SilentlyContinue
try { $serverProc.WaitForExit(15000) | Out-Null } catch { }
Start-Sleep -Milliseconds 500

$finalDbBytes = Get-FileSizeBytes $dbPath
$finalWalBytes = Get-FileSizeBytes $walPath
$finalShmBytes = Get-FileSizeBytes ($dbPath + '-shm')

# ---------------------------------------------------------------------------------------------
# 6) Aggregate Windows process metrics
# ---------------------------------------------------------------------------------------------
$logicalCpus = [int]$env:NUMBER_OF_PROCESSORS
if ($logicalCpus -le 0) { $logicalCpus = 1 }

function Get-ProcessWindowStats {
    param($Rows, [double]$WindowSeconds)
    if (-not $Rows -or $Rows.Count -eq 0) { return $null }
    $ws = @($Rows | ForEach-Object { [double]$_.workingSetMB })
    $private = @($Rows | ForEach-Object { [double]$_.privateMB })
    $handles = @($Rows | ForEach-Object { [double]$_.handles })
    $threads = @($Rows | ForEach-Object { [double]$_.threads })
    $cpuFirst = [double]$Rows[0].cpuSec
    $cpuLast = [double]$Rows[$Rows.Count - 1].cpuSec
    $cpuDelta = $cpuLast - $cpuFirst
    $coresUsed = 0.0
    $cpuPctOneCore = 0.0
    $cpuPctHost = 0.0
    if ($WindowSeconds -gt 0) {
        $coresUsed = $cpuDelta / $WindowSeconds                  # 1.0 == one full logical core
        $cpuPctOneCore = $coresUsed * 100.0
        $cpuPctHost = ($cpuDelta / $WindowSeconds / $logicalCpus) * 100.0
    }
    $steady = @($ws | Select-Object -Last 10)
    return [pscustomobject]@{
        sampleCount      = $Rows.Count
        windowSec        = Round2 $WindowSeconds
        cpuTotalSec      = Round2 $cpuDelta
        cpuCoresUsed     = [math]::Round($coresUsed, 3)
        cpuPercentOneCore = Round2 $cpuPctOneCore
        cpuPercentHost   = Round2 $cpuPctHost
        workingSetPeakMB = Round2 (($ws | Measure-Object -Maximum).Maximum)
        workingSetMeanMB = Round2 (Get-Mean $ws)
        workingSetMedianMB = Round2 (Get-Median $ws)
        workingSetSteadyMB = Round2 (Get-Mean $steady)
        privatePeakMB    = Round2 (($private | Measure-Object -Maximum).Maximum)
        handlePeak       = [int](($handles | Measure-Object -Maximum).Maximum)
        threadPeak       = [int](($threads | Measure-Object -Maximum).Maximum)
    }
}

$baselineStats = $null
$baselineWindow = 0.0
if ($baselineSamples.Count -ge 2) {
    $baselineWindow = ($baselineSamples[$baselineSamples.Count - 1].at - $baselineSamples[0].at).TotalSeconds
    $baselineStats = Get-ProcessWindowStats -Rows $baselineSamples -WindowSeconds $baselineWindow
}
$loadWindow = ($loadEnd.ToUniversalTime() - $loadStart.ToUniversalTime()).TotalSeconds
$loadStats = Get-ProcessWindowStats -Rows $samples -WindowSeconds $loadWindow

$dbGrowthBytes = ($finalDbBytes + $finalWalBytes) - ($seedDbBytes + $seedWalBytes)

# Per-second series from the client result (send window only).
$seriesRows = @()
if ($result.series) {
    $phases = $result.phases
    foreach ($point in $result.series) {
        if ($point.second -ge [math]::Floor($phases.sendStartSec) -and $point.second -le [math]::Ceiling($phases.sendEndSec)) {
            $seriesRows += $point
        }
    }
}

# ---------------------------------------------------------------------------------------------
# 7) Write summary.json / summary.md
# ---------------------------------------------------------------------------------------------
$machine = [pscustomobject]@{
    os           = [System.Environment]::OSVersion.VersionString
    psVersion    = $PSVersionTable.PSVersion.ToString()
    logicalCpus  = $logicalCpus
    goVersion    = $goVersion
    toolBytes    = $ToolBuild.Length
    serverExe    = $ServerExe
    serverBytes  = (Get-Item -LiteralPath $ServerExe).Length
    serverSha256 = (Get-FileHash -LiteralPath $ServerExe -Algorithm SHA256).Hash
    workspace    = $WorkspaceRoot
}

$configOut = [pscustomobject]@{
    connections        = $Connections
    accountsSeeded     = $Accounts
    durationSec        = $DurationSec
    ratePerConn        = $RatePerConn
    targetAggregateQps = Round2 ($RatePerConn * $Connections)
    warmupSec          = $WarmupSec
    connectConcurrency = $ConnectConcurrency
    baseUrl            = $baseUrl
    port               = $port
    outDir             = $OutDir
}

$dbOut = [pscustomobject]@{
    seedSqliteBytes = $seedDbBytes
    seedWalBytes    = $seedWalBytes
    loadSqliteBytes = $loadDbBytes
    loadWalBytes    = $loadWalBytes
    finalSqliteBytes = $finalDbBytes
    finalWalBytes   = $finalWalBytes
    finalShmBytes   = $finalShmBytes
    growthBytes     = $dbGrowthBytes
    growthMB        = Round2 ($dbGrowthBytes / 1MB)
}

$probeOut = [pscustomobject]@{
    readyzOk        = $ready
    readyzAfterOk   = $postReadyzOk
    infoBefore      = $infoBody
    infoAfter       = $postInfoBody
}

$summary = [pscustomobject]@{
    generatedAt   = (Get-Date).ToUniversalTime().ToString('o')
    elapsedSec    = Round2 ((Get-Date) - $script:StartedAt).TotalSeconds
    machine       = $machine
    config        = $configOut
    result        = $result
    process       = [pscustomobject]@{
        baseline = $baselineStats
        load     = $loadStats
        samplesCsv = $SamplesCsv
    }
    sqlite        = $dbOut
    probes        = $probeOut
    loadExitCode  = $loadExit
    keepData      = [bool]$KeepData
    dataDir       = $DataDir
}
$summary | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath $SummaryJson -Encoding UTF8

# Markdown summary
$md = New-Object System.Collections.ArrayList
[void]$md.Add('# pod-server P1 Batch 3 load test summary (auto-generated)')
[void]$md.Add('')
[void]$md.Add("- generatedAt: $($summary.generatedAt)")
[void]$md.Add("- server: ``$ServerExe`` ($($machine.serverBytes) bytes, sha256=$($machine.serverSha256))")
[void]$md.Add("- go: $goVersion; host: $($machine.os); logicalCpus: $logicalCpus")
[void]$md.Add("- baseUrl: $baseUrl; outDir: $OutDir")
[void]$md.Add('')
[void]$md.Add('## Config')
[void]$md.Add('')
[void]$md.Add('| item | value |')
[void]$md.Add('|---|---|')
[void]$md.Add("| connections | $($configOut.connections) |")
[void]$md.Add("| accounts seeded | $($configOut.accountsSeeded) |")
[void]$md.Add("| duration | $($configOut.durationSec) s |")
[void]$md.Add("| rate per connection | $($configOut.ratePerConn) msg/s |")
[void]$md.Add("| target aggregate QPS | $($configOut.targetAggregateQps) msg/s |")
[void]$md.Add("| warmup | $($configOut.warmupSec) s |")
[void]$md.Add('')
[void]$md.Add('## Connections (GET /stream)')
[void]$md.Add('')
[void]$md.Add('| metric | value |')
[void]$md.Add('|---|---|')
[void]$md.Add("| attempted | $($result.connect.attempted) |")
[void]$md.Add("| header ok | $($result.connect.headerOk) |")
[void]$md.Add("| hello ok | $($result.connect.helloOk) |")
[void]$md.Add("| failed | $($result.connect.failed) |")
[void]$md.Add("| header latency p50/p95/p99 (ms) | $($result.connect.headerLatency.p50Ms) / $($result.connect.headerLatency.p95Ms) / $($result.connect.headerLatency.p99Ms) |")
[void]$md.Add("| hello latency p50/p95/p99 (ms) | $($result.connect.helloLatency.p50Ms) / $($result.connect.helloLatency.p95Ms) / $($result.connect.helloLatency.p99Ms) |")
[void]$md.Add('')
[void]$md.Add('## Message send (POST /conversations/{id}/messages)')
[void]$md.Add('')
[void]$md.Add('| metric | value |')
[void]$md.Add('|---|---|')
[void]$md.Add("| attempted | $($result.send.attempted) |")
[void]$md.Add("| ok | $($result.send.ok) |")
[void]$md.Add("| failed | $($result.send.failed) |")
[void]$md.Add("| 429 rate_limited | $($result.send.status429) |")
[void]$md.Add("| idempotent duplicates (validity: must be 0) | $($result.send.duplicates) |")
[void]$md.Add("| seq drift (validity: must be 0) | $($result.send.seqDrifts) |")
[void]$md.Add("| HTTP latency p50/p95/p99/max (ms) | $($result.send.latency.p50Ms) / $($result.send.latency.p95Ms) / $($result.send.latency.p99Ms) / $($result.send.latency.maxMs) |")
[void]$md.Add('')
[void]$md.Add('## SSE end-to-end latency (send -> message frame)')
[void]$md.Add('')
[void]$md.Add('| metric | value |')
[void]$md.Add('|---|---|')
[void]$md.Add("| message frames matched | $($result.sse.e2eLatency.count) |")
[void]$md.Add("| p50/p95/p99/max (ms) | $($result.sse.e2eLatency.p50Ms) / $($result.sse.e2eLatency.p95Ms) / $($result.sse.e2eLatency.p99Ms) / $($result.sse.e2eLatency.maxMs) |")
[void]$md.Add("| unexpected disconnects | $($result.sse.unexpectedDisconnects) |")
[void]$md.Add("| read errors | $($result.sse.readErrors) |")
[void]$md.Add("| closed frames | $($result.sse.closedFrames) |")
[void]$md.Add("| unmatched arrivals/starts | $($result.pairing.unmatchedArrivals) / $($result.pairing.unmatchedStarts) |")
[void]$md.Add("| pairing mismatches (excluded from latency) | $($result.pairing.mismatched) |")
[void]$md.Add('')
if ($result.latencyDiagnostics -and $result.latencyDiagnostics.slowPairs -and $result.latencyDiagnostics.slowPairs.Count -gt 0) {
    [void]$md.Add('## Tail attribution (slowPairs: >100ms e2e, first 10 of up to 200)')
    [void]$md.Add('')
    [void]$md.Add('| conn | account | e2e ms | send->commit ms | commit->arrival ms | post response ms |')
    [void]$md.Add('|---|---|---|---|---|---|')
    foreach ($pair in @($result.latencyDiagnostics.slowPairs | Select-Object -First 10)) {
        [void]$md.Add("| $($pair.connIndex) | $($pair.account) | $($pair.e2eMs) | $($pair.sendToServerCommitMs) | $($pair.arrivalMinusServerAtMs) | $($pair.postResponseMs) |")
    }
    [void]$md.Add('')
}
[void]$md.Add('## Windows process metrics (server pid)')
[void]$md.Add('')
[void]$md.Add('| window | samples | window s | cpu cores used | cpu % one core | cpu s | WS peak MB | WS median MB | WS steady MB | private peak MB | handles peak | threads peak |')
[void]$md.Add('|---|---|---|---|---|---|---|---|---|---|---|---|')
if ($baselineStats) {
    [void]$md.Add("| idle baseline | $($baselineStats.sampleCount) | $($baselineStats.windowSec) | $($baselineStats.cpuCoresUsed) | $($baselineStats.cpuPercentOneCore) | $($baselineStats.cpuTotalSec) | $($baselineStats.workingSetPeakMB) | $($baselineStats.workingSetMedianMB) | $($baselineStats.workingSetSteadyMB) | $($baselineStats.privatePeakMB) | $($baselineStats.handlePeak) | $($baselineStats.threadPeak) |")
}
[void]$md.Add("| load | $($loadStats.sampleCount) | $($loadStats.windowSec) | $($loadStats.cpuCoresUsed) | $($loadStats.cpuPercentOneCore) | $($loadStats.cpuTotalSec) | $($loadStats.workingSetPeakMB) | $($loadStats.workingSetMedianMB) | $($loadStats.workingSetSteadyMB) | $($loadStats.privatePeakMB) | $($loadStats.handlePeak) | $($loadStats.threadPeak) |")
[void]$md.Add('')
[void]$md.Add('## SQLite (temp dataDir)')
[void]$md.Add('')
[void]$md.Add('| metric | bytes | MB |')
[void]$md.Add('|---|---|---|')
[void]$md.Add("| after seed (sqlite+wal) | $($seedDbBytes + $seedWalBytes) | $(Round2 (($seedDbBytes + $seedWalBytes) / 1MB)) |")
[void]$md.Add("| after load (sqlite+wal) | $($loadDbBytes + $loadWalBytes) | $(Round2 (($loadDbBytes + $loadWalBytes) / 1MB)) |")
[void]$md.Add("| after server stop (sqlite+wal) | $($finalDbBytes + $finalWalBytes) | $(Round2 (($finalDbBytes + $finalWalBytes) / 1MB)) |")
[void]$md.Add("| growth (final - seed) | $dbGrowthBytes | $(Round2 ($dbGrowthBytes / 1MB)) |")
[void]$md.Add('')
[void]$md.Add('## Health after load')
[void]$md.Add('')
[void]$md.Add("- readyz after load: $postReadyzOk")
[void]$md.Add('')
if ($seriesRows.Count -gt 0) {
    [void]$md.Add('## Per-second throughput (send window)')
    [void]$md.Add('')
    [void]$md.Add('| second | sent | received | errors | late>100ms | late>1s |')
    [void]$md.Add('|---|---|---|---|---|---|')
    foreach ($row in $seriesRows) {
        [void]$md.Add("| $($row.second) | $($row.sent) | $($row.received) | $($row.errors) | $($row.late100ms) | $($row.late1000ms) |")
    }
    [void]$md.Add('')
}
$mdText = $md -join "`n"
Set-Content -LiteralPath $SummaryMd -Value $mdText -Encoding UTF8

# ---------------------------------------------------------------------------------------------
# 8) Optional cleanup of the temporary dataDir
# ---------------------------------------------------------------------------------------------
$cleaned = $false
if (-not $KeepData) {
    try {
        if (Test-Path -LiteralPath $DataDir) { Remove-Item -Recurse -Force -LiteralPath $DataDir }
        $cleaned = -not (Test-Path -LiteralPath $DataDir)
        Write-Host "[loadtest] temp dataDir cleaned: $DataDir"
    }
    catch {
        Write-Warning "failed to clean temp dataDir ${DataDir}: $_"
    }
}
else {
    Write-Host "[loadtest] -KeepData given, temp dataDir kept: $DataDir"
}

# ---------------------------------------------------------------------------------------------
# 9) Final console summary
# ---------------------------------------------------------------------------------------------
Write-Host ''
Write-Host '================ load test summary ================'
Write-Host ("connections   : {0}/{1} hello ok, {2} failed" -f $result.connect.helloOk, $result.connect.attempted, $result.connect.failed)
Write-Host ("hello p50/p99 : {0} / {1} ms" -f $result.connect.helloLatency.p50Ms, $result.connect.helloLatency.p99Ms)
Write-Host ("send          : {0} attempted, {1} ok, {2} failed, {3} 429" -f $result.send.attempted, $result.send.ok, $result.send.failed, $result.send.status429)
Write-Host ("send HTTP     : p50={0} p95={1} p99={2} ms" -f $result.send.latency.p50Ms, $result.send.latency.p95Ms, $result.send.latency.p99Ms)
Write-Host ("SSE e2e       : count={0} p50={1} p95={2} p99={3} max={4} ms" -f $result.sse.e2eLatency.count, $result.sse.e2eLatency.p50Ms, $result.sse.e2eLatency.p95Ms, $result.sse.e2eLatency.p99Ms, $result.sse.e2eLatency.maxMs)
Write-Host ("server RSS    : idle={0} MB, load peak={1} MB, load median={2} MB" -f $baselineStats.workingSetMedianMB, $loadStats.workingSetPeakMB, $loadStats.workingSetMedianMB)
Write-Host ("server CPU    : load avg={0}% of one core ({1} cores used), total={2} s" -f $loadStats.cpuPercentOneCore, $loadStats.cpuCoresUsed, $loadStats.cpuTotalSec)
Write-Host ("server handles: peak={0}; threads peak={1}" -f $loadStats.handlePeak, $loadStats.threadPeak)
Write-Host ("sqlite growth : {0} MB (final {1} MB)" -f (Round2 ($dbGrowthBytes / 1MB)), (Round2 (($finalDbBytes + $finalWalBytes) / 1MB)))
Write-Host ("results       : {0}" -f $SummaryJson)
Write-Host ("report input  : {0}" -f $SummaryMd)
Write-Host ("temp dataDir  : cleaned={0}" -f $cleaned)
Write-Host '==================================================='

if (-not $postReadyzOk) {
    Write-Warning 'readyz was not 200 after the load window (server may be saturated or unhealthy)'
}
