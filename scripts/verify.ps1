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
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
# docker, go y node escriben UTF-8; sin esto PowerShell 5.1 estropea las tildes en los registros.
$savedEncoding = [Console]::OutputEncoding
try { [Console]::OutputEncoding = $Utf8NoBom } catch { Write-Verbose 'sin consola' }

New-Item -ItemType Directory -Force -Path $LogsDir | Out-Null
# Un corte a mitad no puede dejar el informe correcto de una ejecución anterior.
if (Test-Path $ReportPath) { Remove-Item -Force $ReportPath }

function Write-Report {
  param(
    [string]$Commit,
    [string]$ImageId,
    [bool]$Dirty,
    [array]$Results
  )
  $report = [ordered]@{
    commit    = $Commit
    image_id  = $(if ([string]::IsNullOrWhiteSpace($ImageId)) { $null } else { $ImageId })
    dirty     = $Dirty
    timestamp = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
    steps     = $Results
  }
  $json = $report | ConvertTo-Json -Depth 5
  [System.IO.File]::WriteAllText($ReportPath, ($json -replace "`r`n", "`n") + "`n", $Utf8NoBom)
}

function Write-SummaryAndExit {
  param(
    [string]$Commit,
    [array]$Results
  )
  Write-Host ''
  Write-Host "Resumen de verificación ($Commit):"
  $hasFailure = $false
  foreach ($r in $Results) {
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
  try { [Console]::OutputEncoding = $savedEncoding } catch { Write-Verbose 'sin consola' }
  if ($hasFailure) { exit 1 }
  exit 0
}

function New-NotRunResult {
  param([string]$Name, [string]$Reason)
  return [PSCustomObject]@{
    name             = $Name
    status           = 'not_run'
    duration_seconds = 0
    log              = (Join-Path $LogsDir "$Name.log")
    error            = $Reason
  }
}

# Exigir árbol de Git limpio (docs/verificacion.md §5).
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$global:LASTEXITCODE = 0
$gitStatus = & git -C $RepoRoot status --porcelain 2>&1
$gitStatusCode = $LASTEXITCODE
$ErrorActionPreference = $prevEap
if ($gitStatusCode -ne 0) {
  throw "No se pudo consultar git status: $($gitStatus -join "`n")"
}
$isDirty = -not [string]::IsNullOrWhiteSpace(($gitStatus -join "`n"))
if (-not $PermitirSucio -and $isDirty) {
  throw 'El árbol de Git no está limpio. Haz commit o limpia los cambios antes de ejecutar verify.ps1.'
}

$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$global:LASTEXITCODE = 0
$commitRaw = & git -C $RepoRoot rev-parse HEAD 2>&1
$commitCode = $LASTEXITCODE
$ErrorActionPreference = $prevEap
$commit = ($commitRaw -join "`n").Trim()
if ($commitCode -ne 0 -or [string]::IsNullOrWhiteSpace($commit)) {
  throw 'No se pudo obtener el commit actual (HEAD).'
}

function Ensure-CacheVolume {
  param([string]$VolumeName)
  $prev = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  $global:LASTEXITCODE = 0
  $existing = & docker volume ls -q --filter "name=^${VolumeName}$" 2>&1
  $lsCode = $LASTEXITCODE
  if ($lsCode -ne 0) {
    $ErrorActionPreference = $prev
    throw "No se pudo consultar volúmenes Docker para ${VolumeName}: $($existing -join "`n")"
  }
  if ([string]::IsNullOrWhiteSpace(($existing -join ''))) {
    $global:LASTEXITCODE = 0
    $createOut = & docker volume create --label heraldmesh=true --label heraldmesh.cache=true $VolumeName 2>&1
    $createCode = $LASTEXITCODE
    $ErrorActionPreference = $prev
    if ($createCode -ne 0) {
      throw "No se pudo crear el volumen de caché ${VolumeName}: $($createOut -join "`n")"
    }
    return
  }
  $ErrorActionPreference = $prev
}

Write-Host "Iniciando verificación para commit $commit..."
try {
  Ensure-CacheVolume -VolumeName $GoModVolume
  Ensure-CacheVolume -VolumeName $GoBuildVolume
} catch {
  $reason = $_.Exception.Message
  $earlyResults = @(
    (New-NotRunResult -Name 'go' -Reason $reason),
    (New-NotRunResult -Name 'panel' -Reason $reason),
    (New-NotRunResult -Name 'worker' -Reason $reason),
    (New-NotRunResult -Name 'aceptacion' -Reason $reason)
  )
  Write-Report -Commit $commit -ImageId $null -Dirty $isDirty -Results $earlyResults
  Write-SummaryAndExit -Commit $commit -Results $earlyResults
}

# Los tres primeros pasos corren en paralelo mediante Jobs de PowerShell 5.1.
# El paso de Go prueba el commit exportado, como el CI: así el panel puede recompilar web/dist al mismo tiempo sin que
# go:embed lo lea a medias. Con -PermitirSucio se monta la carpeta tal como está.
$goSource = ''
if (-not $isDirty) {
  $goSource = Join-Path $LogsDir 'fuente.tar'
  $prevEap = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  $global:LASTEXITCODE = 0
  $archiveOut = & git -C $RepoRoot archive --format=tar -o $goSource $commit 2>&1
  $archiveCode = $LASTEXITCODE
  $ErrorActionPreference = $prevEap
  if ($archiveCode -ne 0) { throw "git archive falló: $($archiveOut -join "`n")" }
}

$goJob = Start-Job -Name 'go' -ArgumentList $RepoRoot, $GoRaceImage, $GoModVolume, $GoBuildVolume, (Join-Path $LogsDir 'go.log'), $goSource -ScriptBlock {
  param($root, $image, $modVol, $buildVol, $logFile, $source)
  $ErrorActionPreference = 'Continue'
  $utf8 = New-Object System.Text.UTF8Encoding($false)
  try { [Console]::OutputEncoding = $utf8 } catch { Write-Verbose 'sin consola' }
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  $status = 'ok'
  $errMsg = $null
  $lines = New-Object System.Collections.Generic.List[string]
  try {
    $script = @'
set -e
if [ -f /fuente.tar ]; then mkdir /tmp/src && tar -xf /fuente.tar -C /tmp/src && cd /tmp/src; fi
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
  echo "Archivos sin formato:"
  echo "$unformatted"
  exit 1
fi
go vet ./...
go test -race ./...
go test -count=1 -run TestFlood ./internal/app
'@ -replace "`r`n", "`n"
    # Base64 evita que PowerShell 5.1 rompa comillas dobles y $ al invocar sh -c.
    $b64 = [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($script))
    $mountRoot = $root -replace '\\', '/'
    $sourceMount = @()
    if ($source) { $sourceMount = @('-v', (($source -replace '\\', '/') + ':/fuente.tar:ro')) }
    $global:LASTEXITCODE = 0
    $out = & docker run --rm @sourceMount `
      --label heraldmesh=true `
      -v "${mountRoot}:/src:ro" `
      -v "${modVol}:/go/pkg/mod" `
      -v "${buildVol}:/root/.cache/go-build" `
      -w /src `
      -e CGO_ENABLED=1 `
      $image `
      sh -c "echo $b64 | base64 -d | sh" 2>&1
    $code = $LASTEXITCODE
    foreach ($item in $out) { $lines.Add(($item.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '')) }
    if ($code -ne 0) {
      $status = 'failed'
      $errMsg = "Código de salida: $code"
    }
  } catch {
    $status = 'failed'
    $errMsg = $_.Exception.Message
    $lines.Add($errMsg)
  } finally {
    [System.IO.File]::WriteAllText($logFile, ($lines -join "`n") + "`n", $utf8)
    $sw.Stop()
  }
  [PSCustomObject]@{
    name             = 'go'
    status           = $status
    duration_seconds = [math]::Round($sw.Elapsed.TotalSeconds, 2)
    log              = $logFile
    error            = $errMsg
  }
}

$panelJob = Start-Job -Name 'panel' -ArgumentList $RepoRoot, (Join-Path $LogsDir 'panel.log') -ScriptBlock {
  param($root, $logFile)
  $ErrorActionPreference = 'Continue'
  $utf8 = New-Object System.Text.UTF8Encoding($false)
  try { [Console]::OutputEncoding = $utf8 } catch { Write-Verbose 'sin consola' }
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  $webDir = Join-Path $root 'web'
  $status = 'ok'
  $errMsg = $null
  $lines = New-Object System.Collections.Generic.List[string]
  if (-not (Test-Path (Join-Path $webDir 'package.json'))) {
    $status = 'not_run'
    $errMsg = 'No existe web/package.json.'
    $lines.Add($errMsg)
  } else {
    Push-Location $webDir
    try {
      foreach ($cmd in @(
        @{ Label = 'npm ci'; Args = @('ci') },
        @{ Label = 'npm test'; Args = @('test') },
        @{ Label = 'npm run build'; Args = @('run', 'build') }
      )) {
        $lines.Add("=== $($cmd.Label) ===")
        $global:LASTEXITCODE = 0
        $out = & npm @($cmd.Args) 2>&1
        $code = $LASTEXITCODE
        foreach ($item in $out) { $lines.Add(($item.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '')) }
        if ($code -ne 0) {
          $status = 'failed'
          $errMsg = "$($cmd.Label) salió con $code"
          break
        }
      }
    } catch {
      $status = 'failed'
      $errMsg = $_.Exception.Message
      $lines.Add($errMsg)
    } finally {
      Pop-Location
    }
  }
  [System.IO.File]::WriteAllText($logFile, ($lines -join "`n") + "`n", $utf8)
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
  $utf8 = New-Object System.Text.UTF8Encoding($false)
  try { [Console]::OutputEncoding = $utf8 } catch { Write-Verbose 'sin consola' }
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  $status = 'ok'
  $errMsg = $null
  $lines = New-Object System.Collections.Generic.List[string]
  $workerDir = Join-Path $root 'deploy\worker'
  $runnerDir = Join-Path $root 'test\worker-runner'

  foreach ($target in @(
    @{ Label = 'deploy/worker'; Dir = $workerDir },
    @{ Label = 'test/worker-runner'; Dir = $runnerDir }
  )) {
    $lines.Add("=== $($target.Label) ===")
    if (-not (Test-Path $target.Dir)) {
      $status = 'failed'
      $errMsg = "No existe el directorio $($target.Label)."
      $lines.Add($errMsg)
      break
    }
    Push-Location $target.Dir
    try {
      $global:LASTEXITCODE = 0
      $out = & node --test 2>&1
      $code = $LASTEXITCODE
      foreach ($item in $out) { $lines.Add(($item.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '')) }
      if ($code -ne 0) {
        $status = 'failed'
        $errMsg = "$($target.Label) node --test salió con $code"
        break
      }
    } catch {
      $status = 'failed'
      $errMsg = $_.Exception.Message
      $lines.Add($errMsg)
      break
    } finally {
      Pop-Location
    }
  }

  # El paso de Go corre en un contenedor sin node y omite esta prueba; aquí se ejecuta de verdad.
  if ($status -eq 'ok') {
    $lines.Add('=== test/acceptance: arranque del Worker ===')
    Push-Location $root
    try {
      $global:LASTEXITCODE = 0
      $out = & go test -count=1 -timeout 120s -v -run '^TestStartWorkerProcessWithSpaces$' ./test/acceptance 2>&1
      $code = $LASTEXITCODE
      foreach ($item in $out) { $lines.Add(($item.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '')) }
      if ($code -ne 0 -or -not ($out -match '--- PASS: TestStartWorkerProcessWithSpaces')) {
        $status = 'failed'
        $errMsg = "La prueba de arranque del Worker no se ejecutó correctamente (código $code)"
      }
    } catch {
      $status = 'failed'
      $errMsg = $_.Exception.Message
      $lines.Add($errMsg)
    } finally {
      Pop-Location
    }
  }

  [System.IO.File]::WriteAllText($logFile, ($lines -join "`n") + "`n", $utf8)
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
  $res = Receive-Job -Job $job -ErrorAction SilentlyContinue
  Remove-Job -Job $job -Force
  if ($null -eq $res) {
    $results += New-NotRunResult -Name $job.Name -Reason 'El trabajo no devolvió resultado.'
  } else {
    # Start-Job añade propiedades propias (RunspaceId...) que no forman parte del informe.
    $results += $res | Select-Object name, status, duration_seconds, log, error
  }
}

# Aceptación corre después para no alterar tiempos por carga paralela.
$imageId = $null
$acceptanceLog = Join-Path $LogsDir 'aceptacion.log'
$acceptanceResult = New-NotRunResult -Name 'aceptacion' -Reason $null
$accLines = New-Object System.Collections.Generic.List[string]

$parallelFailed = @($results | Where-Object { $_.status -ne 'ok' }).Count -gt 0
if (-not $parallelFailed) {
  $swAcc = [System.Diagnostics.Stopwatch]::StartNew()
  $prevEap = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  Push-Location $RepoRoot
  try {
    $accLines.Add('=== docker build heraldmesh:dev ===')
    $global:LASTEXITCODE = 0
    $buildOut = & docker build --build-arg VERSION=dev -t heraldmesh:dev . 2>&1
    $buildCode = $LASTEXITCODE
    foreach ($item in $buildOut) { $accLines.Add(($item.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '')) }
    if ($buildCode -ne 0) {
      $acceptanceResult.status = 'failed'
      $acceptanceResult.error = "docker build salió con $buildCode"
    } else {
      $global:LASTEXITCODE = 0
      $inspectOut = & docker image inspect heraldmesh:dev --format '{{.Id}}' 2>&1
      $inspectCode = $LASTEXITCODE
      if ($inspectCode -ne 0 -or [string]::IsNullOrWhiteSpace(($inspectOut -join ''))) {
        $acceptanceResult.status = 'failed'
        $acceptanceResult.error = "No se pudo obtener el ID de heraldmesh:dev (salida $inspectCode)"
        foreach ($item in $inspectOut) { $accLines.Add(($item.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '')) }
      } else {
        $imageId = ($inspectOut -join '').Trim()
        $accLines.Add("`n=== go run ./test/acceptance ===")
        $accLogsDir = Join-Path $LogsDir 'acceptance-logs'
        New-Item -ItemType Directory -Force -Path $accLogsDir | Out-Null
        $global:LASTEXITCODE = 0
        $runOut = & go run ./test/acceptance -image heraldmesh:dev -logs $accLogsDir 2>&1
        $runCode = $LASTEXITCODE
        foreach ($item in $runOut) { $accLines.Add(($item.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '')) }
        if ($runCode -ne 0) {
          $acceptanceResult.status = 'failed'
          $acceptanceResult.error = "test/acceptance salió con $runCode"
        } else {
          $acceptanceResult.status = 'ok'
        }
      }
    }
  } catch {
    $acceptanceResult.status = 'failed'
    $acceptanceResult.error = $_.Exception.Message
    $accLines.Add($_.Exception.Message)
  } finally {
    Pop-Location
    $ErrorActionPreference = $prevEap
    [System.IO.File]::WriteAllText($acceptanceLog, ($accLines -join "`n") + "`n", $Utf8NoBom)
    $swAcc.Stop()
    $acceptanceResult.duration_seconds = [math]::Round($swAcc.Elapsed.TotalSeconds, 2)
  }
} else {
  $acceptanceResult.status = 'not_run'
  $acceptanceResult.error = 'Omitido por fallo previo en los pasos paralelos.'
  [System.IO.File]::WriteAllText($acceptanceLog, $acceptanceResult.error + "`n", $Utf8NoBom)
}
$results += $acceptanceResult

# Panel, Worker y aceptación leen la carpeta: si cambió durante la ejecución, no se probó ese commit.
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$global:LASTEXITCODE = 0
$headAfter = (& git -C $RepoRoot rev-parse HEAD 2>&1) -join "`n"
$headCode = $LASTEXITCODE
$statusAfter = (& git -C $RepoRoot status --porcelain 2>&1) -join "`n"
$statusCode = $LASTEXITCODE
$ErrorActionPreference = $prevEap
if ($headCode -ne 0 -or $statusCode -ne 0 -or $headAfter.Trim() -ne $commit -or (-not $isDirty -and $statusAfter.Trim())) {
  Write-Warning "El commit o los archivos cambiaron durante la verificación: $statusAfter"
  $isDirty = $true
  foreach ($r in $results) {
    if ($r.status -eq 'ok') { $r.status = 'failed'; $r.error = 'El commit o los archivos cambiaron durante la verificación.' }
  }
}
if ($goSource -and (Test-Path $goSource)) { Remove-Item -Force $goSource }

Write-Report -Commit $commit -ImageId $imageId -Dirty $isDirty -Results $results
Write-SummaryAndExit -Commit $commit -Results $results
