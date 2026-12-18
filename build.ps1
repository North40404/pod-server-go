# pod-server-go build script (Windows dev host, P1-A)
#
# NOTE: this file is intentionally ASCII-only. Windows PowerShell 5.1 parses .ps1
# files without a BOM as ANSI, so non-ASCII comments/strings can break parsing.
#
# Targets (-Target):
#   build  (default) build Windows binary dist\pod-server.exe and inject build info via -ldflags
#   cross            cross-compile Linux/amd64 static binary dist\pod-server-linux-amd64 (CGO_ENABLED=0) + .sha256
#   test             go test ./...
#   vet              go vet ./...
#   deps             go mod download (needs network on first run; generates go.sum)
#
# Toolchain and caches (P1 plan section 2: toolchain is not on PATH, caches must stay in the workspace):
#   - Go 1.27.5 install root: D:\codework\toolchains\go  (override with -GoRoot)
#   - GOPATH    -> <workspace>\tmp\build-cache\go\gopath
#   - GOCACHE   -> <workspace>\tmp\build-cache\go\gocache
#   - GOTMPDIR  -> <workspace>\tmp\build-cache\go\gobuild
#   - GOMODCACHE = GOPATH\pkg\mod
#   - GOPROXY   -> https://goproxy.cn,direct  (override with -GoProxy or an existing env var)
#   - GOTOOLCHAIN=local: never auto-download another toolchain
#
# P1-A is not built locally by the authoring sub-agent: the lead runs this script
# at the integration point and reports compiler errors back.

[CmdletBinding()]
param(
    [ValidateSet('build', 'cross', 'test', 'vet', 'deps')]
    [string]$Target = 'build',
    [string]$GoRoot = 'D:\codework\toolchains\go',
    [string]$GoProxy = '',
    [string]$GoToolchain = 'local',
    [string]$Version = '',
    [string]$Commit = '',
    [string]$BuildDate = ''
)

$ErrorActionPreference = 'Stop'

$Root = $PSScriptRoot
$WorkspaceRoot = Split-Path -Parent $Root
$DistDir = Join-Path $Root 'dist'
$CacheRoot = Join-Path $WorkspaceRoot 'tmp\build-cache\go'

# ---------------------------------------------------------------------------------------------
# Resolve build metadata (version/commit/build date) for -ldflags -X internal/buildinfo
# ---------------------------------------------------------------------------------------------
function Get-BuildMetadata {
    param(
        [string]$Root,
        [string]$Version,
        [string]$Commit,
        [string]$BuildDate
    )
    $resolvedVersion = $Version
    $resolvedCommit = $Commit
    $resolvedDate = $BuildDate
    if (-not $resolvedDate) {
        $resolvedDate = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    }
    if (-not $resolvedVersion -or -not $resolvedCommit) {
        $git = Get-Command git -ErrorAction SilentlyContinue
        if ($git) {
            Push-Location $Root
            try {
                if (-not $resolvedVersion) {
                    $described = & git describe --tags --dirty --always 2>$null
                    if ($LASTEXITCODE -eq 0 -and $described) {
                        $resolvedVersion = ($described | Select-Object -First 1).Trim()
                    }
                }
                if (-not $resolvedCommit) {
                    $shortHash = & git rev-parse --short HEAD 2>$null
                    if ($LASTEXITCODE -eq 0 -and $shortHash) {
                        $resolvedCommit = ($shortHash | Select-Object -First 1).Trim()
                    }
                }
            }
            finally {
                Pop-Location
            }
        }
    }
    if (-not $resolvedVersion) { $resolvedVersion = 'dev' }
    if (-not $resolvedCommit) { $resolvedCommit = 'none' }
    return @{ Version = $resolvedVersion; Commit = $resolvedCommit; BuildDate = $resolvedDate }
}

# ---------------------------------------------------------------------------------------------
# Toolchain and cache environment (P1 plan section 2)
# ---------------------------------------------------------------------------------------------
$goExe = Join-Path (Join-Path $GoRoot 'bin') 'go.exe'
if (-not (Test-Path -LiteralPath $goExe)) {
    $fallback = Get-Command go -ErrorAction SilentlyContinue
    if (-not $fallback) {
        throw "go not found: $goExe does not exist and PATH has no go. Install Go 1.27.5 or pass -GoRoot."
    }
    $goExe = $fallback.Source
}
$goBin = Split-Path -Parent $goExe

$env:PATH = "$goBin;$env:PATH"
$env:GOPATH = Join-Path $CacheRoot 'gopath'
$env:GOCACHE = Join-Path $CacheRoot 'gocache'
$env:GOTMPDIR = Join-Path $CacheRoot 'gobuild'
$env:GOMODCACHE = Join-Path $env:GOPATH 'pkg\mod'
if ($GoProxy) {
    $env:GOPROXY = $GoProxy
}
elseif (-not $env:GOPROXY) {
    $env:GOPROXY = 'https://goproxy.cn,direct'
}
$env:CGO_ENABLED = '0'
$env:GOTOOLCHAIN = $GoToolchain

foreach ($dir in @($env:GOPATH, $env:GOCACHE, $env:GOTMPDIR, $DistDir)) {
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }
}

$metadata = Get-BuildMetadata -Root $Root -Version $Version -Commit $Commit -BuildDate $BuildDate
$ldflags = "-s -w -X pod-server-go/internal/buildinfo.Version=$($metadata.Version) " +
    "-X pod-server-go/internal/buildinfo.Commit=$($metadata.Commit) " +
    "-X pod-server-go/internal/buildinfo.BuildDate=$($metadata.BuildDate)"

Write-Host "[pod-server-go] target   = $Target"
Write-Host "[pod-server-go] go       = $goExe"
Write-Host "[pod-server-go] GOPATH   = $env:GOPATH"
Write-Host "[pod-server-go] GOCACHE  = $env:GOCACHE"
Write-Host "[pod-server-go] GOTMPDIR = $env:GOTMPDIR"
Write-Host "[pod-server-go] GOPROXY  = $env:GOPROXY"
Write-Host "[pod-server-go] version  = $($metadata.Version) ($($metadata.Commit), $($metadata.BuildDate))"

# ---------------------------------------------------------------------------------------------
# Run the selected target from the module root (so ./cmd/pod-server resolves)
# ---------------------------------------------------------------------------------------------
$exitCode = 0
Push-Location $Root
try {
    switch ($Target) {
        'build' {
            $output = Join-Path $DistDir 'pod-server.exe'
            & $goExe build -trimpath -ldflags $ldflags -o $output ./cmd/pod-server
            $exitCode = $LASTEXITCODE
            if ($exitCode -eq 0) { Write-Host "[pod-server-go] output: $output" }
        }
        'cross' {
            $output = Join-Path $DistDir 'pod-server-linux-amd64'
            $env:GOOS = 'linux'
            $env:GOARCH = 'amd64'
            try {
                & $goExe build -trimpath -ldflags $ldflags -o $output ./cmd/pod-server
                $exitCode = $LASTEXITCODE
            }
            finally {
                Remove-Item Env:\GOOS -ErrorAction SilentlyContinue
                Remove-Item Env:\GOARCH -ErrorAction SilentlyContinue
            }
            if ($exitCode -eq 0) {
                $hash = (Get-FileHash -LiteralPath $output -Algorithm SHA256).Hash.ToLower()
                "$hash  pod-server-linux-amd64" | Set-Content -LiteralPath (Join-Path $DistDir 'pod-server-linux-amd64.sha256') -Encoding ascii
                Write-Host "[pod-server-go] output: $output (static, CGO_ENABLED=0, .sha256 written)"
            }
        }
        'test' {
            & $goExe test ./...
            $exitCode = $LASTEXITCODE
        }
        'vet' {
            & $goExe vet ./...
            $exitCode = $LASTEXITCODE
        }
        'deps' {
            Write-Host '[pod-server-go] go mod download (needs network on first run, generates go.sum)'
            & $goExe mod download
            $exitCode = $LASTEXITCODE
        }
    }
}
finally {
    Pop-Location
}

if ($exitCode -ne 0) {
    Write-Host "[pod-server-go] FAILED, exit code $exitCode" -ForegroundColor Red
    exit $exitCode
}
Write-Host '[pod-server-go] done' -ForegroundColor Green
