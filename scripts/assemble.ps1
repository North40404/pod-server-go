# assemble.ps1 — 构建 pod-server-go 并收集到 project-dev
# 用法（PowerShell）：
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\assemble.ps1 -Version v0.2.0-p1-batch2
param(
  [string]$Version = 'v0.1.0-p1-batch1'
)
$ErrorActionPreference = 'Stop'
$PT = 'D:\DeepSeek\DSH_Workspace\work_workspace\project-dev'
$CACHE = 'D:\DeepSeek\DSH_Workspace\work_workspace\tmp\build-cache'

$env:RUSTUP_HOME = 'D:\codework\toolchains\rust\rustup'
$env:PATH = "C:\codework-env\cargo\bin;D:\codework\toolchains\go\bin;" + $env:PATH
$env:GOCACHE = Join-Path $CACHE 'go\gocache'
$env:GOPATH = Join-Path $CACHE 'go\gopath'
$env:GOMODCACHE = Join-Path $CACHE 'go\gopath\pkg\mod'
$env:GOPROXY = 'https://goproxy.cn,direct'
$env:GOTOOLCHAIN = 'local'

$SRC = Join-Path $PT 'pod-server-go'
$OUT = Join-Path $SRC "builds\$Version"
New-Item -ItemType Directory -Force -Path $OUT | Out-Null
$exe = Join-Path $OUT 'pod-server.exe'

Push-Location $SRC
try {
  & 'D:\codework\toolchains\go\bin\go.exe' build -trimpath -ldflags "-s -w -X pod-server-go/internal/buildinfo.Version=$Version" -o $exe ./cmd/pod-server
  if ($LASTEXITCODE -ne 0) { throw "go build failed: $LASTEXITCODE" }
  $hash = (Get-FileHash $exe -Algorithm SHA256).Hash
  $size = (Get-Item $exe).Length
  "built: $exe  ($size B)"
  "sha256: $hash"
  "version: $Version"
} finally {
  Pop-Location
}
