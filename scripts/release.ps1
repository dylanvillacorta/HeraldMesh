#Requires -Version 5.1
<#
.SYNOPSIS
  Construye todos los artefactos locales de release en dist/ y la imagen multiarquitectura.
.DESCRIPTION
  Genera:
    - dist/heraldmesh-<Version>-linux-amd64.tar.gz (binario con permiso 0755)
    - dist/heraldmesh-<Version>-linux-arm64.tar.gz (binario con permiso 0755)
    - dist/heraldmesh-<Version>-despliegue.zip (deploy/node, deploy/worker y docs/despliegue.md con rutas '/')
    - dist/SHA256SUMS
    - dist/release.json (versión, commit e ID de la imagen)
    - Imagen local ghcr.io/dylanvillacorta/heraldmesh:<Version> con linux/amd64 y linux/arm64
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [ValidatePattern('^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$', Options = 'None')]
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

$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$global:LASTEXITCODE = 0
$revRaw = & git -C $RepoRoot rev-parse HEAD 2>&1
$revCode = $LASTEXITCODE
$global:LASTEXITCODE = 0
$dirtyOut = & git -C $RepoRoot status --porcelain 2>&1
$ErrorActionPreference = $prevEap
$revision = ($revRaw -join "`n").Trim()
if ($revCode -ne 0 -or [string]::IsNullOrWhiteSpace($revision)) {
  throw 'No se pudo obtener el commit actual (HEAD).'
}
if ($LASTEXITCODE -ne 0) { throw 'No se pudo consultar git status.' }
if (-not [string]::IsNullOrWhiteSpace(($dirtyOut -join "`n"))) {
  throw 'El árbol de Git no está limpio: el release se construye de un commit (docs/verificacion.md, sección 6).'
}
$created = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')

$expectedFiles = @(
  "heraldmesh-$Version-linux-amd64.tar.gz",
  "heraldmesh-$Version-linux-arm64.tar.gz",
  "heraldmesh-$Version-despliegue.zip"
)
foreach ($ef in $expectedFiles) {
  $efPath = Join-Path $DistDir $ef
  if (Test-Path $efPath) { Remove-Item -Force $efPath }
}
$shaPath = Join-Path $DistDir 'SHA256SUMS'
$releaseJsonPath = Join-Path $DistDir 'release.json'
# Se borran primero: un fallo a mitad no puede dejar datos de una construcción anterior.
foreach ($old in @($shaPath, $releaseJsonPath)) {
  if (Test-Path $old) { Remove-Item -Force $old }
}

Write-Host "Construyendo panel (web/) para $Version..."
Push-Location $WebDir
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
try {
  $global:LASTEXITCODE = 0
  & npm ci
  if ($LASTEXITCODE -ne 0) { throw "npm ci falló en web/ (código $LASTEXITCODE)." }
  $global:LASTEXITCODE = 0
  & npm run build
  if ($LASTEXITCODE -ne 0) { throw "npm run build falló en web/ (código $LASTEXITCODE)." }
} finally {
  $ErrorActionPreference = $prevEap
  Pop-Location
}

Write-Host 'Lanzando en paralelo: imagen multiarquitectura, binarios tar.gz y paquete de despliegue...'

# Trabajo 1: Imagen multiarquitectura cargada en el Docker local.
$imageJob = Start-Job -Name 'image' -ArgumentList $RepoRoot, $ImageTag, $Version, $created, $revision -ScriptBlock {
  param($root, $tag, $ver, $createdAt, $rev)
  $ErrorActionPreference = 'Continue'
  try { [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false) } catch { Write-Verbose 'sin consola' }
  Push-Location $root
  try {
    $global:LASTEXITCODE = 0
    $out = & docker buildx build `
      --platform linux/amd64,linux/arm64 `
      --build-arg "VERSION=$ver" `
      --build-arg "CREATED=$createdAt" `
      --build-arg "REVISION=$rev" `
      -t $tag `
      --load `
      . 2>&1
    $code = $LASTEXITCODE
    if ($code -ne 0) {
      throw "docker buildx build falló (código $code):`n$(($out | ForEach-Object { $_.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '' }) -join "`n")"
    }
  } finally {
    Pop-Location
  }
  return "Imagen multiarquitectura cargada: $tag"
}

# Trabajo 2: Binarios linux/amd64 y linux/arm64 en .tar.gz con permiso 0755.
$binsJob = Start-Job -Name 'binaries' -ArgumentList $RepoRoot, $DistDir, $Version, $GoAlpineImage -ScriptBlock {
  param($root, $dist, $ver, $goImg)
  $ErrorActionPreference = 'Continue'
  try { [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false) } catch { Write-Verbose 'sin consola' }
  $mountRoot = $root -replace '\\', '/'
  $mountDist = $dist -replace '\\', '/'
  $modVol = 'heraldmesh-verify-gomod'
  $buildVol = 'heraldmesh-verify-gobuild'

  foreach ($vol in @($modVol, $buildVol)) {
    $global:LASTEXITCODE = 0
    $existing = & docker volume ls -q --filter "name=^${vol}$" 2>&1
    if ($LASTEXITCODE -ne 0) {
      throw "No se pudo consultar volúmenes Docker: $($existing -join "`n")"
    }
    if ([string]::IsNullOrWhiteSpace(($existing -join ''))) {
      $global:LASTEXITCODE = 0
      $cout = & docker volume create --label heraldmesh=true --label heraldmesh.cache=true $vol 2>&1
      if ($LASTEXITCODE -ne 0) {
        throw "No se pudo crear el volumen ${vol}: $($cout -join "`n")"
      }
    }
  }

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
"@ -replace "`r`n", "`n"
  # Base64 evita que PowerShell 5.1 rompa comillas dobles y $ al invocar sh -c.
  $b64 = [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($sh))
  $global:LASTEXITCODE = 0
  $out = & docker run --rm `
    --label heraldmesh=true `
    -v "${mountRoot}:/src:ro" `
    -v "${mountDist}:/dist" `
    -v "${modVol}:/go/pkg/mod" `
    -v "${buildVol}:/root/.cache/go-build" `
    -w /src `
    $goImg `
    sh -c "echo $b64 | base64 -d | sh" 2>&1
  $code = $LASTEXITCODE
  if ($code -ne 0) {
    throw "Error al compilar binarios tar.gz (código $code):`n$(($out | ForEach-Object { $_.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '' }) -join "`n")"
  }
  return "Binarios generados: heraldmesh-$ver-linux-amd64.tar.gz, heraldmesh-$ver-linux-arm64.tar.gz"
}

# Trabajo 3: Paquete de despliegue .zip con rutas POSIX ('/') para extracción limpia en Linux.
$zipJob = Start-Job -Name 'deploy-zip' -ArgumentList $RepoRoot, $DistDir, $Version -ScriptBlock {
  param($root, $dist, $ver)
  $ErrorActionPreference = 'Stop'
  Add-Type -AssemblyName System.IO.Compression
  Add-Type -AssemblyName System.IO.Compression.FileSystem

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

    $fs = [System.IO.File]::Open($zipPath, [System.IO.FileMode]::CreateNew)
    try {
      $archive = New-Object System.IO.Compression.ZipArchive($fs, [System.IO.Compression.ZipArchiveMode]::Create, $false)
      try {
        $stagePrefix = $stage.TrimEnd('\', '/') + [System.IO.Path]::DirectorySeparatorChar
        $files = Get-ChildItem -Path $stage -Recurse -File | Sort-Object FullName
        foreach ($file in $files) {
          $rel = $file.FullName.Substring($stagePrefix.Length) -replace '\\', '/'
          $entry = $archive.CreateEntry($rel, [System.IO.Compression.CompressionLevel]::Optimal)
          $inStream = [System.IO.File]::OpenRead($file.FullName)
          $outStream = $entry.Open()
          try {
            $inStream.CopyTo($outStream)
          } finally {
            $outStream.Dispose()
            $inStream.Dispose()
          }
        }
      } finally {
        $archive.Dispose()
      }
    } finally {
      $fs.Dispose()
    }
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

# Verificar que la imagen multiarquitectura realmente tenga binarios de ambas arquitecturas.
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$expectedMachines = @{
  'linux/amd64' = 62
  'linux/arm64' = 183
}
foreach ($plat in @('linux/amd64', 'linux/arm64')) {
  $cid = $null
  $tmpBin = Join-Path ([System.IO.Path]::GetTempPath()) ("hm-bin-" + [System.Guid]::NewGuid().ToString('N'))
  try {
    $global:LASTEXITCODE = 0
    $cidRaw = & docker create --label heraldmesh=true --platform $plat $ImageTag version 2>&1
    if ($LASTEXITCODE -ne 0) {
      throw "No se pudo inspeccionar $ImageTag ($plat): $($cidRaw -join "`n")"
    }
    $cid = ($cidRaw -join '').Trim()
    $global:LASTEXITCODE = 0
    $cpOut = & docker cp "${cid}:/heraldmesh" $tmpBin 2>&1
    if ($LASTEXITCODE -ne 0) {
      throw "No se pudo extraer /heraldmesh de $ImageTag ($plat): $($cpOut -join "`n")"
    }
    $bytes = [System.IO.File]::ReadAllBytes($tmpBin)
    if ($bytes.Length -lt 20 -or $bytes[0] -ne 0x7F -or $bytes[1] -ne 0x45 -or $bytes[2] -ne 0x4C -or $bytes[3] -ne 0x46) {
      throw "El binario /heraldmesh de $ImageTag ($plat) no es un ELF válido."
    }
    $machine = [BitConverter]::ToUInt16($bytes, 18)
    if ($machine -ne $expectedMachines[$plat]) {
      throw "Arquitectura ELF incorrecta en $ImageTag ($plat): e_machine=$machine, esperada=$($expectedMachines[$plat])."
    }
  } finally {
    if ($cid) { & docker rm $cid 2>$null | Out-Null }
    if (Test-Path $tmpBin) { Remove-Item -Force $tmpBin }
  }
}
$ErrorActionPreference = $prevEap

# Generar dist/SHA256SUMS.
$sumLines = @()
foreach ($name in $expectedFiles) {
  $filePath = Join-Path $DistDir $name
  if (-not (Test-Path $filePath)) {
    throw "Falta el artefacto esperado: $filePath"
  }
  $hash = (Get-FileHash -Path $filePath -Algorithm SHA256).Hash.ToLowerInvariant()
  $sumLines += "$hash  $name"
}
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
[System.IO.File]::WriteAllText($shaPath, ($sumLines -join "`n") + "`n", $utf8NoBom)

# Anotar el commit solo si no cambió durante la construcción.
$ErrorActionPreference = 'Continue'
$global:LASTEXITCODE = 0
$revAfter = (& git -C $RepoRoot rev-parse HEAD 2>&1) -join "`n"
$revAfterCode = $LASTEXITCODE
$dirtyAfter = (& git -C $RepoRoot status --porcelain 2>&1) -join "`n"
$dirtyAfterCode = $LASTEXITCODE
$imageId = (& docker image inspect $ImageTag --format '{{.Id}}' 2>&1) -join "`n"
$imageIdCode = $LASTEXITCODE
$ErrorActionPreference = 'Stop'
if ($revAfterCode -ne 0 -or $dirtyAfterCode -ne 0 -or $revAfter.Trim() -ne $revision -or $dirtyAfter.Trim()) {
  throw "El commit o los archivos cambiaron durante la construcción; vuelve a ejecutar release.ps1. $dirtyAfter"
}
if ($imageIdCode -ne 0) { throw "No se pudo leer el ID de ${ImageTag}: $imageId" }
$releaseInfo = [ordered]@{ version = $Version; commit = $revision; image_id = $imageId.Trim(); created = $created }
[System.IO.File]::WriteAllText($releaseJsonPath, (($releaseInfo | ConvertTo-Json) -replace "`r`n", "`n") + "`n", $utf8NoBom)

Write-Host ''
Write-Host "Release $Version construido en ${DistDir}:"
foreach ($name in $expectedFiles) {
  Write-Host "  - $name"
}
Write-Host '  - SHA256SUMS'
Write-Host "  - release.json (commit $revision)"
Write-Host "  - Imagen local: $ImageTag (linux/amd64, linux/arm64)"
