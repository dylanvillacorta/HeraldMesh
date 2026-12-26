#Requires -Version 5.1
<#
.SYNOPSIS
  Verificación completa en local equivalente a los trabajos del CI.
.DESCRIPTION
  Ejecuta en paralelo:
    - Go: gofmt -l ., go vet ./..., go test -race ./... en contenedor golang:1.27.5
    - Panel: npm ci, npm test, npm run build en web/
    - Worker: node --test en deploy/worker/ y test/worker-runner/
  Y después:
    - Aceptación: construye heraldmesh:dev y ejecuta go run ./test/acceptance
  Guarda los logs en dist/verificacion/ y el resumen en dist/verificacion.json.
#>
[CmdletBinding()]
param(
  [switch]$PermitirSucio
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$GoRaceImage = 'golang:1.27.5@sha256:3e9fdd830830e9c6005d172aefd8a14aa1fd193c9975c6cb244b7810173f6d1a'
$GoModVolume = 'heraldmesh-verify-gomod'
$GoBuildVolume = 'heraldmesh-verify-gobuild'

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$DistDir = Join-Path $RepoRoot 'dist'
$LogsDir = Join-Path $DistDir 'verificacion'
$ReportPath = Join-Path $DistDir 'verificacion.json'

New-Item -ItemType Directory -Force -Path $LogsDir | Out-Null

# Exigir árbol de Git limpio (docs/verificacion.md §5).
$gitStatus = (& git -C $RepoRoot status --porcelain) 2>&1
if ($LASTEXITCODE -ne 0) {
  throw "No se pudo consultar git status: $gitStatus"
}
if (-not $PermitirSucio -and -not [string]::IsNullOrWhiteSpace(($gitStatus -join "`n"))) {
  throw "El árbol de Git no está limpio. Haz commit o limpia los cambios antes de ejecutar verify.ps1."
}

$commit = (& git -C $RepoRoot rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($commit)) {
  throw 'No se pudo obtener el commit actual (HEAD).'
}

function Invoke-LoggedStep {
  param(
    [Parameter(Mandatory)][string]$Name,
    [Parameter(Mandatory)][string]$LogFile,
    [Parameter(Mandatory)][scriptblock]$Action
  )
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  $status = 'ok'
  $errorMsg = $null
  try {
    & $Action *>&1 | Tee-Object -FilePath $LogFile | Out-Null
    if ($LASTEXITCODE -ne 0) {
      $status = 'failed'
      $errorMsg = "Código de salida: $LASTEXITCODE"
    }
  } catch {
    $status = 'failed'
    $errorMsg = $_.Exception.Message
    $_ | Out-String | Add-Content -Path $LogFile -Encoding UTF8
  }
  $sw.Stop()
  return [PSCustomObject]@{
    name             = $Name
    status           = $status
    duration_seconds = [math]::Round($sw.Elapsed.TotalSeconds, 2)
    log              = $LogFile
    error            = $errorMsg
  }
}

function Ensure-CacheVolume {
  param([string]$VolumeName)
  $existing = (& docker volume ls -q --filter "name=^${VolumeName}$") 2>$null
  if ([string]::IsNullOrWhiteSpace(($existing -join ''))) {
    & docker volume create --label heraldmesh=true --label heraldmesh.cache=true $VolumeName | Out-Null
    if ($LASTEXITCODE -ne 0) {
      throw "No se pudo crear el volumen de caché $VolumeName"
    }
  }
}

Write-Host "Iniciando verificación para commit $commit..."
Ensure-CacheVolume -VolumeName $GoModVolume
Ensure-CacheVolume -VolumeName $GoBuildVolume

# Los tres primeros pasos corren en paralelo mediante Jobs de PowerShell 5.1.
$goJob = Start-Job -Name 'go' -ArgumentList $RepoRoot, $GoRaceImage, $GoModVolume, $GoBuildVolume, (Join-Path $LogsDir 'go.log') -ScriptBlock {
  param($root, $image, $modVol, $buildVol, $logFile)
  $ErrorActionPreference = 'Continue'
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  $script = @'
set -e
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
  echo "Archivos sin formato:"
  echo "$unformatted"
  exit 1
fi
go vet ./...
go test -race ./...
'@
  $scriptUnix = $script -replace "`r`n", "`n"
  $mountRoot = $root -replace '\\', '/'
  & docker run --rm `
    --label heraldmesh=true `
    -v "${mountRoot}:/src:ro" `
    -v "${modVol}:/go/pkg/mod" `
    -v "${buildVol}:/root/.cache/go-build" `
    -w /src `
    -e CGO_ENABLED=1 `
    $image `
    sh -c $scriptUnix *> $logFile
  $code = $LASTEXITCODE
  $sw.Stop()
  [PSCustomObject]@{
    name             = 'go'
    status           = $(if ($code -eq 0) { 'ok' } else { 'failed' })
    duration_seconds = [math]::Round($sw.Elapsed.TotalSeconds, 2)
    log              = $logFile
    error            = $(if ($code -eq 0) { $null } else { "Código de salida: $code" })
  }
}

$panelJob = Start-Job -Name 'panel' -ArgumentList $RepoRoot, (Join-Path $LogsDir 'panel.log') -ScriptBlock {
  param($root, $logFile)
  $ErrorActionPreference = 'Continue'
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  $webDir = Join-Path $root 'web'
  $status = 'ok'
  $errMsg = $null
  Push-Location $webDir
  try {
    & npm ci *> $logFile
    if ($LASTEXITCODE -ne 0) { $status = 'failed'; $errMsg = "npm ci salió con $LASTEXITCODE" }
    if ($status -eq 'ok') {
      & npm test *>> $logFile
      if ($LASTEXITCODE -ne 0) { $status = 'failed'; $errMsg = "npm test salió con $LASTEXITCODE" }
    }
    if ($status -eq 'ok') {
      & npm run build *>> $logFile
      if ($LASTEXITCODE -ne 0) { $status = 'failed'; $errMsg = "npm run build salió con $LASTEXITCODE" }
    }
  } finally {
    Pop-Location
  }
  $sw.Stop()
  [PSCustomObject]@{
    name             = 'panel'
    status           = $status
    duration_seconds = [math]::Round($sw.Elapsed.TotalSeconds, 2)
    log              = $logFile
    error            = $errMsg
  }
}

$workerJob = Start-Job -Name 'worker' -ArgumentList $RepoRoot, (Join-Path $LogsDir 'worker.log') -ScriptBlock {
  param($root, $logFile)
  $ErrorActionPreference = 'Continue'
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  $status = 'ok'
  $errMsg = $null
  $workerDir = Join-Path $root 'deploy\worker'
  $runnerDir = Join-Path $root 'test\worker-runner'

  "=== deploy/worker ===" | Set-Content -Path $logFile -Encoding UTF8
  Push-Location $workerDir
  try {
    & node --test *>> $logFile
    if ($LASTEXITCODE -ne 0) { $status = 'failed'; $errMsg = "deploy/worker node --test salió con $LASTEXITCODE" }
  } finally {
    Pop-Location
  }

  if ($status -eq 'ok' -and (Test-Path $runnerDir)) {
    "`n=== test/worker-runner ===" | Add-Content -Path $logFile -Encoding UTF8
    Push-Location $runnerDir
    try {
      & node --test *>> $logFile
      if ($LASTEXITCODE -ne 0) { $status = 'failed'; $errMsg = "test/worker-runner node --test salió con $LASTEXITCODE" }
    } finally {
      Pop-Location
    }
  }
  $sw.Stop()
  [PSCustomObject]@{
    name             = 'worker'
    status           = $status
    duration_seconds = [math]::Round($sw.Elapsed.TotalSeconds, 2)
    log              = $logFile
    error            = $errMsg
  }
}

$parallelJobs = @($goJob, $panelJob, $workerJob)
Wait-Job -Job $parallelJobs | Out-Null
$results = @()
foreach ($job in $parallelJobs) {
  $res = Receive-Job -Job $job
  Remove-Job -Job $job -Force
  if ($null -eq $res) {
    $results += [PSCustomObject]@{
      name             = $job.Name
      status           = 'not_run'
      duration_seconds = 0
      log              = (Join-Path $LogsDir "$($job.Name).log")
      error            = 'El trabajo no devolvió resultado.'
    }
  } else {
    $results += $res
  }
}

# Aceptación corre después para no alterar tiempos por carga paralela.
$imageId = $null
$acceptanceLog = Join-Path $LogsDir 'aceptacion.log'
$acceptanceResult = [PSCustomObject]@{
  name             = 'aceptacion'
  status           = 'not_run'
  duration_seconds = 0
  log              = $acceptanceLog
  error            = $null
}

$parallelFailed = @($results | Where-Object { $_.status -ne 'ok' }).Count -gt 0
if (-not $parallelFailed) {
  $swAcc = [System.Diagnostics.Stopwatch]::StartNew()
  Push-Location $RepoRoot
  try {
    "=== docker build heraldmesh:dev ===" | Set-Content -Path $acceptanceLog -Encoding UTF8
    & docker build --build-arg VERSION=dev -t heraldmesh:dev . *>> $acceptanceLog
    if ($LASTEXITCODE -ne 0) {
      $acceptanceResult.status = 'failed'
      $acceptanceResult.error = "docker build salió con $LASTEXITCODE"
    } else {
      $imageId = (& docker image inspect heraldmesh:dev --format '{{.Id}}').Trim()
      "`n=== go run ./test/acceptance ===" | Add-Content -Path $acceptanceLog -Encoding UTF8
      $accLogsDir = Join-Path $LogsDir 'acceptance-logs'
      New-Item -ItemType Directory -Force -Path $accLogsDir | Out-Null
      & go run ./test/acceptance -image heraldmesh:dev -logs $accLogsDir *>> $acceptanceLog
      if ($LASTEXITCODE -ne 0) {
        $acceptanceResult.status = 'failed'
        $acceptanceResult.error = "test/acceptance salió con $LASTEXITCODE"
      } else {
        $acceptanceResult.status = 'ok'
      }
    }
  } finally {
    Pop-Location
  }
  $swAcc.Stop()
  $acceptanceResult.duration_seconds = [math]::Round($swAcc.Elapsed.TotalSeconds, 2)
} else {
  $acceptanceResult.status = 'not_run'
  $acceptanceResult.error = 'Omitido por fallo previo en los pasos paralelos.'
}
$results += $acceptanceResult

$report = [ordered]@{
  commit    = $commit
  image_id  = $imageId
  timestamp = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
  steps     = $results
}

$json = $report | ConvertTo-Json -Depth 5
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
[System.IO.File]::WriteAllText($ReportPath, ($json -replace "`r`n", "`n") + "`n", $utf8NoBom)

Write-Host ''
Write-Host "Resumen de verificación ($commit):"
$hasFailure = $false
foreach ($r in $results) {
  $tag = switch ($r.status) {
    'ok'      { 'OK' }
    'failed'  { 'FALLO' }
    default   { 'NO EJECUTADO' }
  }
  if ($r.status -ne 'ok') { $hasFailure = $true }
  $detail = if ($r.error) { " - $($r.error)" } else { '' }
  Write-Host ("  [{0}] {1} ({2}s){3}" -f $tag, $r.name, $r.duration_seconds, $detail)
}
Write-Host "Informe: $ReportPath"

if ($hasFailure) {
  exit 1
}
exit 0
