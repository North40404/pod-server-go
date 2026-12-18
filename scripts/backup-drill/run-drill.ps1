# run-drill.ps1 - P1 Batch 3 backup/restore drill entry (Windows dev host).
#
# NOTE: keep this file ASCII-only (Windows PowerShell 5.1 parses BOM-less .ps1 as ANSI).
#
# What it does:
#   1. sets the P1 toolchain/cache env (Go 1.27.5 at D:\codework\toolchains\go, caches under
#      <workspace>\tmp\build-cache, GOPROXY=off so the drill never touches the network);
#   2. builds the drill helper from project-dev/pod-server-go/scripts/backup-drill/drill;
#   3. runs it against the existing builds/v0.2.0-p1-batch2/pod-server.exe with temporary ports
#      and temporary data dirs (removed by default; -Keep keeps them for troubleshooting).
#
# Usage (run from anywhere):
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\backup-drill\run-drill.ps1
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\backup-drill\run-drill.ps1 -Keep
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\backup-drill\run-drill.ps1 -DrillArgs '-help'
#
# Results: tmp/backup-drill/summary.json (JSON evidence) + console progress.

[CmdletBinding()]
param(
    [string]$ServerExe = '',
    [string]$Sqlite3 = 'D:\Tool\android-sdk\platform-tools\sqlite3.exe',
    [string]$WorkRoot = '',
    [string]$Summary = '',
    [switch]$Keep,
    [switch]$SkipBuild,
    [string[]]$DrillArgs = @()
)

$ErrorActionPreference = 'Stop'

$DrillDir = $PSScriptRoot
$ScriptsDir = Split-Path -Parent $DrillDir
$ModuleRoot = Split-Path -Parent $ScriptsDir
$ProjectDevRoot = Split-Path -Parent $ModuleRoot
$WorkspaceRoot = Split-Path -Parent $ProjectDevRoot

if (-not $ServerExe) {
    $ServerExe = Join-Path $ModuleRoot 'builds\v0.2.0-p1-batch2\pod-server.exe'
}
if (-not $WorkRoot) {
    $WorkRoot = Join-Path $WorkspaceRoot 'tmp\backup-drill\runs'
}
if (-not $Summary) {
    $Summary = Join-Path $WorkspaceRoot 'tmp\backup-drill\summary.json'
}

# ---------------------------------------------------------------------------------------------
# Go toolchain and workspace caches (P1 plan section 2)
# ---------------------------------------------------------------------------------------------
$GoRoot = 'D:\codework\toolchains\go'
$GoExe = Join-Path $GoRoot 'bin\go.exe'
if (-not (Test-Path -LiteralPath $GoExe)) {
    $Found = Get-Command go -ErrorAction SilentlyContinue
    if (-not $Found) {
        throw "go not found: $GoExe does not exist and PATH has no go."
    }
    $GoExe = $Found.Source
}
$CacheRoot = Join-Path $WorkspaceRoot 'tmp\build-cache\go'
$env:PATH = "$(Split-Path -Parent $GoExe);$env:PATH"
$env:GOPATH = Join-Path $CacheRoot 'gopath'
$env:GOCACHE = Join-Path $CacheRoot 'gocache'
$env:GOTMPDIR = Join-Path $CacheRoot 'gobuild'
$env:GOMODCACHE = Join-Path $env:GOPATH 'pkg\mod'
$env:GOPROXY = 'off'
$env:GOTOOLCHAIN = 'local'
$env:CGO_ENABLED = '0'

foreach ($Dir in @($env:GOPATH, $env:GOCACHE, $env:GOTMPDIR, (Split-Path -Parent $Summary), $WorkRoot)) {
    if (-not (Test-Path -LiteralPath $Dir)) {
        New-Item -ItemType Directory -Path $Dir -Force | Out-Null
    }
}

if (-not (Test-Path -LiteralPath $ServerExe)) {
    throw "server exe not found: $ServerExe"
}
if (-not (Test-Path -LiteralPath $Sqlite3)) {
    throw "sqlite3 not found: $Sqlite3 (pass -Sqlite3 <path>)"
}

# ---------------------------------------------------------------------------------------------
# Build the drill helper (only this package; other scripts/* in-progress packages are not built)
# ---------------------------------------------------------------------------------------------
$BinDir = Join-Path $WorkspaceRoot 'tmp\backup-drill\bin'
if (-not (Test-Path -LiteralPath $BinDir)) {
    New-Item -ItemType Directory -Path $BinDir -Force | Out-Null
}
$DrillExe = Join-Path $BinDir 'backup-drill.exe'
if (-not $SkipBuild) {
    Write-Host "[backup-drill] go build -> $DrillExe"
    Push-Location $ModuleRoot
    try {
        & $GoExe build -trimpath -o $DrillExe ./scripts/backup-drill/drill
        if ($LASTEXITCODE -ne 0) {
            throw "go build failed: exit $LASTEXITCODE"
        }
    }
    finally {
        Pop-Location
    }
}

# ---------------------------------------------------------------------------------------------
# Run the drill
# ---------------------------------------------------------------------------------------------
$Arguments = @(
    '-exe', $ServerExe,
    '-sqlite3', $Sqlite3,
    '-workdir', $WorkRoot,
    '-summary', $Summary
)
if ($Keep) {
    $Arguments += '-keep'
}
if ($DrillArgs.Count -gt 0) {
    $Arguments += $DrillArgs
}

Write-Host "[backup-drill] exe      = $ServerExe"
Write-Host "[backup-drill] sqlite3  = $Sqlite3"
Write-Host "[backup-drill] workdir  = $WorkRoot"
Write-Host "[backup-drill] summary  = $Summary"
Write-Host "[backup-drill] run..."
& $DrillExe @Arguments
exit $LASTEXITCODE
