#Requires -Version 5.1
<#
.SYNOPSIS
  Publica en producción un release ya construido con scripts/release.ps1.
.DESCRIPTION
  Sin -Aprobado solo valida requisitos y muestra lo que haría.
  Con -Aprobado ejecuta en orden:
    1. Fusión del PR release/<Version> -> main
    2. Tag anotado <Version> en el commit de fusión de origin/main
    3. GitHub Release con los artefactos de dist/
    4. Subida de la imagen multiarquitectura a ghcr.io
    5. Back-merge de origin/main hacia develop
  No construye nada, nunca fuerza un push y es reanudable tras un corte.
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [ValidatePattern('^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$')]
  [string]$Version,
  [switch]$Aprobado,
  [switch]$SinCI
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$DistDir = Join-Path $RepoRoot 'dist'
$ImageTag = "ghcr.io/dylanvillacorta/heraldmesh:$Version"
$PackageArtifacts = @(
  "heraldmesh-$Version-linux-amd64.tar.gz",
  "heraldmesh-$Version-linux-arm64.tar.gz",
  "heraldmesh-$Version-despliegue.zip"
)
$ExpectedArtifacts = $PackageArtifacts + @('SHA256SUMS')
$RequiredVerifySteps = @('go', 'panel', 'worker', 'aceptacion')

function Get-PropValue {
  param($Obj, [string]$Name)
  if ($null -eq $Obj) { return $null }
  $prop = $Obj.PSObject.Properties[$Name]
  if ($null -eq $prop) { return $null }
  return $prop.Value
}

function ConvertTo-ItemArray {
  param($Value)
  $items = New-Object System.Collections.Generic.List[object]
  if ($null -eq $Value) { return @() }
  if ($Value -is [System.Collections.IEnumerable] -and -not ($Value -is [string]) -and -not ($Value -is [System.Collections.IDictionary])) {
    foreach ($el in $Value) {
      if ($null -ne $el) { $items.Add($el) }
    }
    return $items.ToArray()
  }
  $items.Add($Value)
  return $items.ToArray()
}

function Invoke-Native {
  param(
    [Parameter(Mandatory)][string]$Command,
    [Parameter(Mandatory)][string[]]$Arguments,
    [string]$StdinText = $null
  )
  $prev = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  $global:LASTEXITCODE = 0
  try {
    if ($null -ne $StdinText) {
      $out = $StdinText | & $Command @Arguments 2>&1
    } else {
      $out = & $Command @Arguments 2>&1
    }
    $code = $LASTEXITCODE
  } catch {
    return [PSCustomObject]@{ Code = 1; Output = $_.Exception.Message }
  } finally {
    $ErrorActionPreference = $prev
  }
  return [PSCustomObject]@{
    Code   = $code
    Output = (($out | ForEach-Object { $_.ToString() }) -join "`n").Trim()
  }
}

function Assert-GitGuard {
  param(
    [Parameter(Mandatory)][string]$Path,
    [string]$ExpectedBranch = ''
  )
  $topRes = Invoke-Native -Command 'git' -Arguments @('-C', $Path, 'rev-parse', '--show-toplevel')
  if ($topRes.Code -ne 0 -or [string]::IsNullOrWhiteSpace($topRes.Output)) {
    throw "Guardia Git: no se pudo leer rev-parse en $Path"
  }
  $normTop = ($topRes.Output -replace '\\', '/').TrimEnd('/').ToLowerInvariant()
  $normPath = ($Path -replace '\\', '/').TrimEnd('/').ToLowerInvariant()
  if ($normTop -ne $normPath) {
    throw "Guardia Git abortada: toplevel '$($topRes.Output)' no coincide con '$Path'"
  }
  if ($ExpectedBranch -ne '') {
    $brRes = Invoke-Native -Command 'git' -Arguments @('-C', $Path, 'branch', '--show-current')
    if ($brRes.Code -ne 0 -or $brRes.Output -ne $ExpectedBranch) {
      throw "Guardia Git abortada: rama actual '$($brRes.Output)' no es '$ExpectedBranch'"
    }
  }
}

$errors = New-Object System.Collections.Generic.List[string]
$checks = New-Object System.Collections.Generic.List[string]

function Add-Check {
  param([bool]$Ok, [string]$Label, [string]$Detail)
  if ($Ok) {
    $checks.Add("[OK] $Label ($Detail)")
  } else {
    $checks.Add("[FALLO] $Label ($Detail)")
    $errors.Add("$Label`: $Detail")
  }
}

# 1. Sesión de gh.
$ghAuth = Invoke-Native -Command 'gh' -Arguments @('auth', 'status')
Add-Check ($ghAuth.Code -eq 0) 'Sesión de GitHub (gh)' $(if ($ghAuth.Code -eq 0) { 'activa' } else { 'no iniciada (ejecuta gh auth login)' })

# 2. Sesión de ghcr.io (solo lectura: config.json o credential helper sin publicar nada).
$dockerCfgPath = Join-Path $env:USERPROFILE '.docker\config.json'
$ghcrOk = $false
$ghcrDetail = 'sin credencial registrada para ghcr.io'
if (Test-Path $dockerCfgPath) {
  try {
    $dockerCfg = Get-Content -Raw -Path $dockerCfgPath | ConvertFrom-Json
    $authsObj = Get-PropValue -Obj $dockerCfg -Name 'auths'
    $ghcrAuth = Get-PropValue -Obj $authsObj -Name 'ghcr.io'
    $credHelpers = Get-PropValue -Obj $dockerCfg -Name 'credHelpers'
    $helperName = Get-PropValue -Obj $credHelpers -Name 'ghcr.io'
    $storeName = Get-PropValue -Obj $dockerCfg -Name 'credsStore'

    if ($null -ne $ghcrAuth -and -not [string]::IsNullOrWhiteSpace((Get-PropValue -Obj $ghcrAuth -Name 'auth'))) {
      $ghcrOk = $true
      $ghcrDetail = 'credencial configurada en config.json'
    } elseif (-not [string]::IsNullOrWhiteSpace($helperName)) {
      $credRes = Invoke-Native -Command "docker-credential-$helperName" -Arguments @('get') -StdinText 'ghcr.io'
      if ($credRes.Code -eq 0 -and -not [string]::IsNullOrWhiteSpace($credRes.Output)) {
        $ghcrOk = $true
        $ghcrDetail = "credencial presente en credHelper ($helperName)"
      } else {
        $ghcrDetail = "credHelper ($helperName) no tiene sesión para ghcr.io (ejecuta docker login ghcr.io)"
      }
    } elseif (-not [string]::IsNullOrWhiteSpace($storeName)) {
      $credRes = Invoke-Native -Command "docker-credential-$storeName" -Arguments @('get') -StdinText 'ghcr.io'
      if ($credRes.Code -eq 0 -and -not [string]::IsNullOrWhiteSpace($credRes.Output)) {
        $ghcrOk = $true
        $ghcrDetail = "credencial presente en credsStore ($storeName)"
      } else {
        $ghcrDetail = "credsStore ($storeName) no tiene sesión para ghcr.io (ejecuta docker login ghcr.io)"
      }
    }
  } catch {
    $ghcrDetail = "no se pudo leer $dockerCfgPath"
  }
}
Add-Check $ghcrOk 'Sesión de ghcr.io' $ghcrDetail

# 3. Artefactos y SHA256SUMS (exige exactamente todos los artefactos esperados, sin vacíos ni duplicados).
$artifactsOk = $true
$shaPath = Join-Path $DistDir 'SHA256SUMS'
foreach ($f in $ExpectedArtifacts) {
  $fp = Join-Path $DistDir $f
  if (-not (Test-Path $fp)) {
    $artifactsOk = $false
    Add-Check $false "Artefacto $f" 'no encontrado en dist/'
  }
}
if ($artifactsOk) {
  $lines = @(Get-Content -Path $shaPath | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
  if ($lines.Count -eq 0) {
    $artifactsOk = $false
    Add-Check $false 'SHA256SUMS' 'archivo vacío'
  } else {
    $seenNames = New-Object System.Collections.Generic.HashSet[string]([System.StringComparer]::Ordinal)
    foreach ($line in $lines) {
      if ($line -notmatch '^([0-9a-fA-F]{64})\s+\*?(.+)$') {
        $artifactsOk = $false
        Add-Check $false 'SHA256SUMS' "línea con formato inválido: $line"
        continue
      }
      $expectedHash = $matches[1].ToLowerInvariant()
      $name = $matches[2].Trim()
      if (-not $seenNames.Add($name)) {
        $artifactsOk = $false
        Add-Check $false "Suma $name" 'entrada duplicada en SHA256SUMS'
        continue
      }
      if ($PackageArtifacts -notcontains $name) {
        $artifactsOk = $false
        Add-Check $false "Suma $name" 'archivo inesperado en SHA256SUMS'
        continue
      }
      $actualPath = Join-Path $DistDir $name
      $actualHash = (Get-FileHash -Path $actualPath -Algorithm SHA256).Hash.ToLowerInvariant()
      if ($actualHash -ne $expectedHash) {
        $artifactsOk = $false
        Add-Check $false "Suma $name" 'no coincide con SHA256SUMS'
      }
    }
    foreach ($req in $PackageArtifacts) {
      if (-not $seenNames.Contains($req)) {
        $artifactsOk = $false
        Add-Check $false "Suma $req" 'falta entrada en SHA256SUMS'
      }
    }
    if ($artifactsOk) {
      Add-Check $true 'Artefactos y SHA256SUMS' 'todos verificados en dist/'
    }
  }
}

# 4. Imagen local con linux/amd64 y linux/arm64, etiquetas OCI y ID.
$amdRes = Invoke-Native -Command 'docker' -Arguments @('image', 'inspect', '--platform', 'linux/amd64', $ImageTag, '--format', '{{.Os}}/{{.Architecture}}')
$armRes = Invoke-Native -Command 'docker' -Arguments @('image', 'inspect', '--platform', 'linux/arm64', $ImageTag, '--format', '{{.Os}}/{{.Architecture}}')
$imgPlatformsOk = ($amdRes.Code -eq 0 -and $amdRes.Output -eq 'linux/amd64' -and $armRes.Code -eq 0 -and $armRes.Output -eq 'linux/arm64')
Add-Check $imgPlatformsOk "Imagen local $ImageTag" $(if ($imgPlatformsOk) { 'presente con linux/amd64 y linux/arm64' } else { 'falta la imagen local o alguna plataforma' })

$localImageId = $null
$imgLabelRev = $null
$imgLabelVer = $null
if ($imgPlatformsOk) {
  $idRes = Invoke-Native -Command 'docker' -Arguments @('image', 'inspect', $ImageTag, '--format', '{{.Id}}')
  if ($idRes.Code -eq 0) { $localImageId = $idRes.Output }
  # Usar json evita comillas dobles dentro de --format (PowerShell 5.1 las rompe).
  $labelsRes = Invoke-Native -Command 'docker' -Arguments @('image', 'inspect', $ImageTag, '--format', '{{json .Config.Labels}}')
  if ($labelsRes.Code -eq 0 -and -not [string]::IsNullOrWhiteSpace($labelsRes.Output)) {
    try {
      $labelsObj = $labelsRes.Output | ConvertFrom-Json
      $imgLabelRev = [string](Get-PropValue -Obj $labelsObj -Name 'org.opencontainers.image.revision')
      $imgLabelVer = [string](Get-PropValue -Obj $labelsObj -Name 'org.opencontainers.image.version')
    } catch {
      $imgLabelRev = ''
      $imgLabelVer = ''
    }
  }

  # Solo ejecutar docker run con --pull=never cuando la imagen ya existe en local.
  $binRes = Invoke-Native -Command 'docker' -Arguments @('run', '--rm', '--pull=never', '--label', 'heraldmesh=true', $ImageTag, 'version')
  $binVer = if ($binRes.Code -eq 0 -and -not [string]::IsNullOrWhiteSpace($binRes.Output)) {
    ($binRes.Output -split "`r?`n" | Select-Object -First 1).Trim()
  } else {
    ''
  }
  $verOk = ($binRes.Code -eq 0 -and $binVer -eq $Version -and $imgLabelVer -eq $Version)
  Add-Check $verOk 'Versión del binario en la imagen' $(if ($verOk) { $binVer } else { "binario='$binVer', etiqueta='$imgLabelVer', esperada='$Version'" })
} else {
  Add-Check $false 'Versión del binario en la imagen' 'omitida porque falta la imagen local'
}

# 5. PR hacia main (solo OPEN o MERGED; nunca CLOSED sin fusionar; regex escapada) y checks de CI.
$pr = $null
$prListRes = Invoke-Native -Command 'gh' -Arguments @('pr', 'list', '--base', 'main', '--state', 'all', '--limit', '100', '--json', 'number,headRefName,baseRefName,headRefOid,state,title,mergeCommit')
$branchRegex = '^([^/]+/)?release/' + [regex]::Escape($Version) + '$'

if ($prListRes.Code -ne 0) {
  Add-Check $false "PR release/$Version -> main" "no se pudo consultar gh pr list: $($prListRes.Output)"
} else {
  try {
    $prsParsed = $prListRes.Output | ConvertFrom-Json
    $prs = ConvertTo-ItemArray $prsParsed
    $matchingPrs = @(foreach ($candidate in $prs) {
      if ((Get-PropValue -Obj $candidate -Name 'baseRefName') -eq 'main' -and
          (Get-PropValue -Obj $candidate -Name 'headRefName') -match $branchRegex -and
          ((Get-PropValue -Obj $candidate -Name 'state') -in @('OPEN', 'MERGED'))) {
        $candidate
      }
    })
    if ($matchingPrs.Count -eq 1) {
      $pr = $matchingPrs[0]
    } elseif ($matchingPrs.Count -gt 1) {
      $nums = ($matchingPrs | ForEach-Object { '#' + $_.number }) -join ', '
      Add-Check $false "PR release/$Version -> main" "múltiples PRs coinciden ($nums); resuelve la ambigüedad"
    }
  } catch {
    Add-Check $false "PR release/$Version -> main" "respuesta JSON inválida de gh pr list"
  }
}

if ($null -eq $pr -and $prListRes.Code -eq 0) {
  $alreadyAmbiguous = @($errors | Where-Object { $_ -like "PR release/$Version -> main*" }).Count -gt 0
  if (-not $alreadyAmbiguous) {
    Add-Check $false "PR release/$Version -> main" 'no se encontró PR abierto ni fusionado'
  }
} elseif ($null -ne $pr) {
  $prNum = $pr.number
  $prHeadOid = [string](Get-PropValue -Obj $pr -Name 'headRefOid')
  $prState = [string](Get-PropValue -Obj $pr -Name 'state')
  Add-Check $true "PR #$prNum ($prState)" $pr.headRefName

  # La etiqueta org.opencontainers.image.revision debe coincidir con el commit exacto del PR.
  if ($imgPlatformsOk) {
    $revOk = (-not [string]::IsNullOrWhiteSpace($prHeadOid) -and $imgLabelRev -eq $prHeadOid)
    Add-Check $revOk 'Commit de la imagen' $(if ($revOk) { $imgLabelRev } else { "imagen='$imgLabelRev', PR='$prHeadOid'" })
  }

  # Consultar runs y jobs; cualquier fallo de API bloquea (nunca se salta con -SinCI).
  $repoRes = Invoke-Native -Command 'gh' -Arguments @('repo', 'view', '--json', 'nameWithOwner', '--jq', '.nameWithOwner')
  if ($repoRes.Code -ne 0 -or [string]::IsNullOrWhiteSpace($repoRes.Output)) {
    Add-Check $false 'Checks de CI' 'no se pudo determinar el repositorio con gh repo view'
  } else {
    $repoSlug = $repoRes.Output.Trim()
    $runsRes = Invoke-Native -Command 'gh' -Arguments @('api', '--method', 'GET', "repos/$repoSlug/actions/runs", '-f', "head_sha=$prHeadOid", '-f', 'per_page=100')
    $ciQueryFailed = $false
    $realFailures = New-Object System.Collections.Generic.List[string]
    $inProgress = New-Object System.Collections.Generic.List[string]
    $notExecuted = New-Object System.Collections.Generic.List[string]
    $passedRuns = 0

    if ($runsRes.Code -ne 0) {
      $ciQueryFailed = $true
      Add-Check $false 'Checks de CI' "error al consultar actions/runs: $($runsRes.Output)"
    } else {
      try {
        $runsResp = $runsRes.Output | ConvertFrom-Json
        $runsList = ConvertTo-ItemArray (Get-PropValue -Obj $runsResp -Name 'workflow_runs')
        foreach ($run in $runsList) {
          if ($null -eq $run) { continue }
          $runId = Get-PropValue -Obj $run -Name 'id'
          $jobsRes = Invoke-Native -Command 'gh' -Arguments @('api', "repos/$repoSlug/actions/runs/$runId/jobs?per_page=100")
          if ($jobsRes.Code -ne 0) {
            $ciQueryFailed = $true
            Add-Check $false 'Checks de CI' "error al consultar jobs del run $runId"
            break
          }
          $jobsResp = $jobsRes.Output | ConvertFrom-Json
          $jobsList = ConvertTo-ItemArray (Get-PropValue -Obj $jobsResp -Name 'jobs')
          foreach ($job in $jobsList) {
            if ($null -eq $job) { continue }
            $jobName = [string](Get-PropValue -Obj $job -Name 'name')
            $jobStatus = [string](Get-PropValue -Obj $job -Name 'status')
            $jobConclusion = [string](Get-PropValue -Obj $job -Name 'conclusion')
            $jobSteps = ConvertTo-ItemArray (Get-PropValue -Obj $job -Name 'steps')
            $stepCount = $jobSteps.Count

            if ($jobStatus -ne '' -and $jobStatus -ne 'completed') {
              $inProgress.Add("$jobName ($jobStatus)")
            } elseif ($jobConclusion -eq 'success') {
              $passedRuns++
            } elseif ($stepCount -eq 0) {
              # Trabajo completado sin pasos: GitHub Actions no llegó a arrancarlo.
              $notExecuted.Add("$jobName ($jobConclusion)")
            } else {
              $realFailures.Add("$jobName ($jobConclusion)")
            }
          }
        }
      } catch {
        $ciQueryFailed = $true
        Add-Check $false 'Checks de CI' "respuesta JSON inválida de la API de GitHub: $($_.Exception.Message)"
      }
    }

    if (-not $ciQueryFailed) {
      if ($realFailures.Count -gt 0) {
        # Un check que se ejecutó y falló nunca se puede saltar.
        Add-Check $false 'Checks de CI' ('fallaron tras ejecutarse: ' + ($realFailures -join ', '))
      } elseif ($inProgress.Count -gt 0) {
        Add-Check $false 'Checks de CI' ('en curso: ' + ($inProgress -join ', '))
      } elseif ($notExecuted.Count -gt 0 -or $passedRuns -eq 0) {
        if (-not $SinCI) {
          $reason = if ($notExecuted.Count -gt 0) { 'no se ejecutaron: ' + ($notExecuted -join ', ') } else { 'sin checks ejecutados' }
          Add-Check $false 'Checks de CI' "$reason (usa -SinCI solo con dist/verificacion.json válido)"
        } else {
          $verJsonPath = Join-Path $DistDir 'verificacion.json'
          if (-not (Test-Path $verJsonPath)) {
            Add-Check $false 'Verificación local (-SinCI)' 'falta dist/verificacion.json'
          } else {
            try {
              $verData = Get-Content -Raw -Path $verJsonPath | ConvertFrom-Json
              $verCommit = [string](Get-PropValue -Obj $verData -Name 'commit')
              $verImageId = [string](Get-PropValue -Obj $verData -Name 'image_id')
              $verDirty = [bool](Get-PropValue -Obj $verData -Name 'dirty')
              $verSteps = ConvertTo-ItemArray (Get-PropValue -Obj $verData -Name 'steps')
              $stepMap = @{}
              foreach ($st in $verSteps) {
                $sn = [string](Get-PropValue -Obj $st -Name 'name')
                $ss = [string](Get-PropValue -Obj $st -Name 'status')
                if ($sn -ne '') { $stepMap[$sn] = $ss }
              }
              $missingOrBad = @($RequiredVerifySteps | Where-Object { -not $stepMap.ContainsKey($_) -or $stepMap[$_] -ne 'ok' })

              if ($verDirty) {
                Add-Check $false 'Verificación local (-SinCI)' 'verificacion.json se generó sobre un árbol sucio'
              } elseif ($verCommit -ne $prHeadOid) {
                Add-Check $false 'Verificación local (-SinCI)' "commit en verificacion.json ($verCommit) distinto del PR ($prHeadOid)"
              } elseif ($missingOrBad.Count -gt 0) {
                Add-Check $false 'Verificación local (-SinCI)' ('pasos ausentes o no ok: ' + ($missingOrBad -join ', '))
              } elseif ([string]::IsNullOrWhiteSpace($verImageId)) {
                Add-Check $false 'Verificación local (-SinCI)' 'falta image_id en verificacion.json'
              } elseif ($imgPlatformsOk -and $localImageId -and $verImageId -ne $localImageId) {
                Add-Check $false 'Verificación local (-SinCI)' "image_id de verificacion.json ($verImageId) no coincide con la imagen local ($localImageId)"
              } else {
                Add-Check $true 'Verificación local (-SinCI)' "todos los pasos ok para $prHeadOid"
              }
            } catch {
              Add-Check $false 'Verificación local (-SinCI)' "verificacion.json inválido: $($_.Exception.Message)"
            }
          }
        }
      } else {
        Add-Check $true 'Checks de CI' "$passedRuns trabajo(s) en verde"
      }
    }
  }
}

Write-Host ''
Write-Host "Comprobaciones previas para publicar ${Version}:"
foreach ($c in $checks) {
  Write-Host "  $c"
}

if (-not $Aprobado) {
  Write-Host ''
  Write-Host 'Modo simulación (falta -Aprobado). Acciones que se ejecutarían en orden:'
  Write-Host "  1. Fusionar PR release/$Version -> main (si sigue abierto)"
  Write-Host "  2. Crear y subir tag anotado $Version en el merge commit de origin/main (si no existe)"
  Write-Host "  3. Crear GitHub Release $Version con los artefactos de dist/ (si no existe)"
  Write-Host "  4. Subir imagen multiarquitectura $ImageTag a ghcr.io"
  Write-Host '  5. Back-merge de origin/main hacia develop y push (si develop está detrás)'
  if ($errors.Count -gt 0) {
    exit 1
  }
  exit 0
}

if ($errors.Count -gt 0) {
  throw ("No se puede publicar $Version hasta resolver:`n- " + ($errors -join "`n- "))
}

# Precomprobar el estado de Git local ANTES de fusionar nada en producción.
Assert-GitGuard -Path $RepoRoot -ExpectedBranch 'develop'
$dirtyRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'status', '--porcelain')
if ($dirtyRes.Code -ne 0 -or -not [string]::IsNullOrWhiteSpace($dirtyRes.Output)) {
  throw 'El árbol de Git local en develop no está limpio; abortando antes de publicar.'
}
$fetchPre = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'fetch', 'origin', 'develop', 'main', '--tags')
if ($fetchPre.Code -ne 0) {
  throw "git fetch inicial falló: $($fetchPre.Output)"
}
$devSync = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'merge-base', '--is-ancestor', 'origin/develop', 'develop')
if ($devSync.Code -ne 0) {
  throw 'develop local está detrás de origin/develop; actualízalo antes de publicar.'
}

$prHeadOid = [string](Get-PropValue -Obj $pr -Name 'headRefOid')

# 1. Fusión del PR con verificación del commit aprobado (--match-head-commit).
if ((Get-PropValue -Obj $pr -Name 'state') -eq 'OPEN') {
  Write-Host "1/5 Fusionando PR #$($pr.number) (head $prHeadOid)..."
  $mergeRes = Invoke-Native -Command 'gh' -Arguments @('pr', 'merge', [string]$pr.number, '--merge', '--match-head-commit', $prHeadOid, '--subject', "release: $Version")
  if ($mergeRes.Code -ne 0) { throw "No se pudo fusionar el PR #$($pr.number): $($mergeRes.Output)" }
} else {
  Write-Host "1/5 PR #$($pr.number) ya está fusionado; se omite."
}

$prViewRes = Invoke-Native -Command 'gh' -Arguments @('pr', 'view', [string]$pr.number, '--json', 'state,mergeCommit')
if ($prViewRes.Code -ne 0) { throw "No se pudo verificar el merge commit del PR #$($pr.number): $($prViewRes.Output)" }
$prView = $prViewRes.Output | ConvertFrom-Json
if ((Get-PropValue -Obj $prView -Name 'state') -ne 'MERGED') {
  throw "El PR #$($pr.number) no quedó en estado MERGED."
}
$mergeCommitObj = Get-PropValue -Obj $prView -Name 'mergeCommit'
$mergeCommitOid = [string](Get-PropValue -Obj $mergeCommitObj -Name 'oid')
if ([string]::IsNullOrWhiteSpace($mergeCommitOid)) {
  throw "No se encontró el mergeCommit del PR #$($pr.number)."
}

# 2. Tag anotado en el merge commit exacto de origin/main.
Write-Host "2/5 Comprobando/creando tag $Version en $mergeCommitOid..."
Assert-GitGuard -Path $RepoRoot -ExpectedBranch 'develop'
$fetchRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'fetch', 'origin', 'main', '--tags')
if ($fetchRes.Code -ne 0) { throw "git fetch origin main --tags falló: $($fetchRes.Output)" }

$remoteTagRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'ls-remote', '--tags', 'origin', "refs/tags/$Version")
if ($remoteTagRes.Code -ne 0) { throw "git ls-remote falló: $($remoteTagRes.Output)" }
if ([string]::IsNullOrWhiteSpace($remoteTagRes.Output)) {
  $localTagRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'tag', '-l', $Version)
  if ([string]::IsNullOrWhiteSpace($localTagRes.Output)) {
    $tagCreateRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'tag', '-a', $Version, $mergeCommitOid, '-m', "Release $Version")
    if ($tagCreateRes.Code -ne 0) { throw "No se pudo crear el tag ${Version}: $($tagCreateRes.Output)" }
  } else {
    $localTarget = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'rev-list', '-n', '1', $Version)
    if ($localTarget.Code -ne 0 -or $localTarget.Output -ne $mergeCommitOid) {
      throw "El tag local $Version apunta a '$($localTarget.Output)', esperado '$mergeCommitOid'."
    }
  }
  $tagPushRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'push', 'origin', $Version)
  if ($tagPushRes.Code -ne 0) { throw "No se pudo subir el tag ${Version}: $($tagPushRes.Output)" }
} else {
  $remoteTarget = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'rev-list', '-n', '1', $Version)
  if ($remoteTarget.Code -ne 0 -or $remoteTarget.Output -ne $mergeCommitOid) {
    throw "El tag remoto $Version apunta a '$($remoteTarget.Output)', esperado '$mergeCommitOid'."
  }
  Write-Host "    Tag $Version ya existe en origin y apunta a $mergeCommitOid; se omite."
}

# 3. GitHub Release con artefactos (reanudable si quedó a medias).
Write-Host "3/5 Comprobando/creando GitHub Release $Version..."
$relViewRes = Invoke-Native -Command 'gh' -Arguments @('release', 'view', $Version, '--json', 'isDraft,assets')
if ($relViewRes.Code -ne 0) {
  $assetPaths = @($ExpectedArtifacts | ForEach-Object { Join-Path $DistDir $_ })
  $createArgs = @('release', 'create', $Version) + $assetPaths + @('--verify-tag', '--title', "HeraldMesh $Version", '--notes', "Release $Version de HeraldMesh.")
  $relCreateRes = Invoke-Native -Command 'gh' -Arguments $createArgs
  if ($relCreateRes.Code -ne 0) { throw "No se pudo crear el GitHub Release ${Version}: $($relCreateRes.Output)" }
} else {
  $relData = $relViewRes.Output | ConvertFrom-Json
  if ([bool](Get-PropValue -Obj $relData -Name 'isDraft')) {
    throw "El GitHub Release $Version ya existe como borrador (draft); revísalo manualmente."
  }
  $existingAssets = @(foreach ($asset in (ConvertTo-ItemArray (Get-PropValue -Obj $relData -Name 'assets'))) { [string](Get-PropValue -Obj $asset -Name 'name') })
  $missingAssets = @($ExpectedArtifacts | Where-Object { $existingAssets -notcontains $_ })
  if ($missingAssets.Count -gt 0) {
    Write-Host "    Subiendo artefactos faltantes al release: $($missingAssets -join ', ')..."
    $missingPaths = @($missingAssets | ForEach-Object { Join-Path $DistDir $_ })
    $upRes = Invoke-Native -Command 'gh' -Arguments (@('release', 'upload', $Version) + $missingPaths)
    if ($upRes.Code -ne 0) { throw "No se pudieron subir artefactos faltantes: $($upRes.Output)" }
  } else {
    Write-Host "    GitHub Release $Version ya existe con todos los artefactos; se omite."
  }
}

# 4. Subida de la imagen a ghcr.io.
Write-Host "4/5 Subiendo imagen $ImageTag a ghcr.io..."
$pushImgRes = Invoke-Native -Command 'docker' -Arguments @('push', $ImageTag)
if ($pushImgRes.Code -ne 0) { throw "No se pudo subir la imagen ${ImageTag}: $($pushImgRes.Output)" }

# 5. Back-merge de origin/main hacia develop.
Write-Host '5/5 Sincronizando origin/main hacia develop...'
Assert-GitGuard -Path $RepoRoot -ExpectedBranch 'develop'
$ancRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'merge-base', '--is-ancestor', 'origin/main', 'develop')
if ($ancRes.Code -ne 0) {
  $bmRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'merge', '--no-ff', 'origin/main', '-m', "chore: sincronizar release $Version hacia develop")
  if ($bmRes.Code -ne 0) { throw "El back-merge hacia develop falló: $($bmRes.Output)" }
  $pushDevRes = Invoke-Native -Command 'git' -Arguments @('-C', $RepoRoot, 'push', 'origin', 'develop')
  if ($pushDevRes.Code -ne 0) { throw "No se pudo hacer push de develop: $($pushDevRes.Output)" }
} else {
  Write-Host '    develop ya contiene origin/main; se omite.'
}

Write-Host "Publicación de $Version completada."
