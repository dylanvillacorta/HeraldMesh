#Requires -Version 5.1
<#
.SYNOPSIS
  Construye todos los artefactos locales de release en dist/ y la imagen multiarquitectura.
.DESCRIPTION
  Genera:
    - dist/heraldmesh-<Version>-linux-amd64.tar.gz (binario con permiso 0755)
    - dist/heraldmesh-<Version>-linux-arm64.tar.gz (binario con permiso 0755)
    - dist/heraldmesh-<Version>-despliegue.zip (deploy/node, deploy/worker y docs/despliegue.md)
    - dist/SHA256SUMS
    - Imagen local ghcr.io/dylanvillacorta/heraldmesh:<Version> con linux/amd64 y linux/arm64
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [ValidatePattern('^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$')]
  [string]$Version
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$GoAlpineImage = 'golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa'
$ImageRepo = 'ghcr.io/dylanvillacorta/heraldmesh'
$ImageTag = "${ImageRepo}:${Version}"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$DistDir = Join-Path $RepoRoot 'dist'
$WebDir = Join-Path $RepoRoot 'web'
New-Item -ItemType Directory -Force -Path $DistDir | Out-Null

$revision = (& git -C $RepoRoot rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0) {
  throw 'No se pudo obtener el commit actual (HEAD).'
}
$created = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')

Write-Host "Construyendo panel (web/) para $Version..."
Push-Location $WebDir
try {
  & npm ci
  if ($LASTEXITCODE -ne 0) { throw 'npm ci falló en web/.' }
  & npm run build
  if ($LASTEXITCODE -ne 0) { throw 'npm run build falló en web/.' }
} finally {
  Pop-Location
}

Write-Host "Lanzando en paralelo: imagen multiarquitectura, binarios tar.gz y paquete de despliegue..."

# Trabajo 1: Imagen multiarquitectura cargada en el Docker local.
$imageJob = Start-Job -Name 'image' -ArgumentList $RepoRoot, $ImageTag, $Version, $created, $revision -ScriptBlock {
  param($root, $tag, $ver, $createdAt, $rev)
  $ErrorActionPreference = 'Stop'
  Push-Location $root
  try {
    $out = & docker buildx build `
      --platform linux/amd64,linux/arm64 `
      --build-arg "VERSION=$ver" `
      --build-arg "CREATED=$createdAt" `
      --build-arg "REVISION=$rev" `
      -t $tag `
      --load `
      . 2>&1
    if ($LASTEXITCODE -ne 0) {
      throw "docker buildx build falló:`n$($out -join "`n")"
    }
  } finally {
    Pop-Location
  }
  return "Imagen multiarquitectura cargada: $tag"
}

# Trabajo 2: Binarios linux/amd64 y linux/arm64 en .tar.gz con permiso 0755.
$binsJob = Start-Job -Name 'binaries' -ArgumentList $RepoRoot, $DistDir, $Version, $GoAlpineImage -ScriptBlock {
  param($root, $dist, $ver, $goImg)
  $ErrorActionPreference = 'Stop'
  $mountRoot = $root -replace '\\', '/'
  $mountDist = $dist -replace '\\', '/'
  $modVol = 'heraldmesh-verify-gomod'
  $buildVol = 'heraldmesh-verify-gobuild'

  & docker volume create --label heraldmesh=true --label heraldmesh.cache=true $modVol | Out-Null
  & docker volume create --label heraldmesh=true --label heraldmesh.cache=true $buildVol | Out-Null

  $sh = @"
set -e
for ARCH in amd64 arm64; do
  OUT="/tmp/pkg-`$ARCH"
  rm -rf "`$OUT"
  mkdir -p "`$OUT"
  CGO_ENABLED=0 GOOS=linux GOARCH="`$ARCH" go build -trimpath -ldflags="-s -w -X main.version=$ver" -o "`$OUT/heraldmesh" ./cmd/heraldmesh
  chmod 0755 "`$OUT/heraldmesh"
  tar -C "`$OUT" -czf "/dist/heraldmesh-$ver-linux-`$ARCH.tar.gz" heraldmesh
  rm -rf "`$OUT"
done
"@
  $shUnix = $sh -replace "`r`n", "`n"
  $out = & docker run --rm `
    --label heraldmesh=true `
    -v "${mountRoot}:/src:ro" `
    -v "${mountDist}:/dist" `
    -v "${modVol}:/go/pkg/mod" `
    -v "${buildVol}:/root/.cache/go-build" `
    -w /src `
    $goImg `
    sh -c $shUnix 2>&1
  if ($LASTEXITCODE -ne 0) {
    throw "Error al compilar binarios tar.gz:`n$($out -join "`n")"
  }
  return "Binarios generados: heraldmesh-$ver-linux-amd64.tar.gz, heraldmesh-$ver-linux-arm64.tar.gz"
}

# Trabajo 3: Paquete de despliegue .zip con deploy/node, deploy/worker y docs/despliegue.md.
$zipJob = Start-Job -Name 'deploy-zip' -ArgumentList $RepoRoot, $DistDir, $Version -ScriptBlock {
  param($root, $dist, $ver)
  $ErrorActionPreference = 'Stop'
  $zipName = "heraldmesh-$ver-despliegue.zip"
  $zipPath = Join-Path $dist $zipName
  if (Test-Path $zipPath) { Remove-Item -Force $zipPath }

  $stage = Join-Path ([System.IO.Path]::GetTempPath()) ("hm-release-" + [System.Guid]::NewGuid().ToString('N'))
  New-Item -ItemType Directory -Force -Path $stage | Out-Null
  try {
    $nodeDst = Join-Path $stage 'deploy\node'
    $workerDst = Join-Path $stage 'deploy\worker'
    $docsDst = Join-Path $stage 'docs'
    New-Item -ItemType Directory -Force -Path $nodeDst, $workerDst, $docsDst | Out-Null

    Copy-Item -Recurse -Force (Join-Path $root 'deploy\node\*') $nodeDst
    Copy-Item -Recurse -Force (Join-Path $root 'deploy\worker\*') $workerDst
    foreach ($exclude in @('node_modules', '.wrangler')) {
      $exPath = Join-Path $workerDst $exclude
      if (Test-Path $exPath) { Remove-Item -Recurse -Force $exPath }
    }
    Copy-Item -Force (Join-Path $root 'docs\despliegue.md') (Join-Path $docsDst 'despliegue.md')

    Compress-Archive -Path (Join-Path $stage '*') -DestinationPath $zipPath -CompressionLevel Optimal
  } finally {
    if (Test-Path $stage) { Remove-Item -Recurse -Force $stage }
  }
  return "Paquete de despliegue generado: $zipName"
}

$jobs = @($imageJob, $binsJob, $zipJob)
Wait-Job -Job $jobs | Out-Null
$jobErrors = @()
foreach ($job in $jobs) {
  try {
    $msg = Receive-Job -Job $job -ErrorAction Stop
    Write-Host "  [OK] $($job.Name): $msg"
  } catch {
    $jobErrors += "$($job.Name): $($_.Exception.Message)"
    Write-Host "  [FALLO] $($job.Name): $($_.Exception.Message)"
  } finally {
    Remove-Job -Job $job -Force
  }
}

if ($jobErrors.Count -gt 0) {
  throw ("Fallaron tareas de release:`n" + ($jobErrors -join "`n"))
}

# Generar dist/SHA256SUMS.
$artifacts = @(
  "heraldmesh-$Version-linux-amd64.tar.gz",
  "heraldmesh-$Version-linux-arm64.tar.gz",
  "heraldmesh-$Version-despliegue.zip"
)
$sumLines = @()
foreach ($name in $artifacts) {
  $filePath = Join-Path $DistDir $name
  if (-not (Test-Path $filePath)) {
    throw "Falta el artefacto esperado: $filePath"
  }
  $hash = (Get-FileHash -Path $filePath -Algorithm SHA256).Hash.ToLowerInvariant()
  $sumLines += "$hash  $name"
}
$shaPath = Join-Path $DistDir 'SHA256SUMS'
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
[System.IO.File]::WriteAllText($shaPath, ($sumLines -join "`n") + "`n", $utf8NoBom)

Write-Host ''
Write-Host "Release $Version construido en ${DistDir}:"
foreach ($name in $artifacts) {
  Write-Host "  - $name"
}
Write-Host "  - SHA256SUMS"
Write-Host "  - Imagen local: $ImageTag (linux/amd64, linux/arm64)"
