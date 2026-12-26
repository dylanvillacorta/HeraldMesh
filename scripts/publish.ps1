#Requires -Version 5.1
<#
.SYNOPSIS
  Publica en producción un release ya construido con scripts/release.ps1.
.DESCRIPTION
  Sin -Aprobado solo valida requisitos y muestra lo que haría.
  Con -Aprobado ejecuta en orden:
    1. Fusión del PR release/<Version> -> main
    2. Tag anotado <Version> en origin/main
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
$ExpectedArtifacts = @(
  "heraldmesh-$Version-linux-amd64.tar.gz",
  "heraldmesh-$Version-linux-arm64.tar.gz",
  "heraldmesh-$Version-despliegue.zip",
  'SHA256SUMS'
)

function Assert-GitGuard {
  param(
    [Parameter(Mandatory)][string]$Path,
    [string]$ExpectedBranch = ''
  )
  $top = (& git -C $Path rev-parse --show-toplevel).Trim()
  if ($LASTEXITCODE -ne 0) {
    throw "Guardia Git: no se pudo leer rev-parse en $Path"
  }
  $normTop = ($top -replace '\\', '/').TrimEnd('/').ToLowerInvariant()
  $normPath = ($Path -replace '\\', '/').TrimEnd('/').ToLowerInvariant()
  if ($normTop -ne $normPath) {
    throw "Guardia Git abortada: toplevel '$top' no coincide con '$Path'"
  }
  if ($ExpectedBranch -ne '') {
    $branch = (& git -C $Path branch --show-current).Trim()
    if ($branch -ne $ExpectedBranch) {
      throw "Guardia Git abortada: rama actual '$branch' no es '$ExpectedBranch'"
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
& gh auth status *> $null
Add-Check ($LASTEXITCODE -eq 0) 'Sesión de GitHub (gh)' $(if ($LASTEXITCODE -eq 0) { 'activa' } else { 'no iniciada (ejecuta gh auth login)' })

# 2. Sesión de ghcr.io (comprobar credencial en config.json de Docker sin publicar nada).
$dockerCfgPath = Join-Path $env:USERPROFILE '.docker\config.json'
$ghcrOk = $false
$ghcrDetail = 'sin credencial registrada para ghcr.io'
if (Test-Path $dockerCfgPath) {
  try {
    $dockerCfg = Get-Content -Raw -Path $dockerCfgPath | ConvertFrom-Json
    $hasAuth = $false
    if ($null -ne $dockerCfg.PSObject.Properties['auths'] -and $null -ne $dockerCfg.auths.PSObject.Properties['ghcr.io']) {
      $hasAuth = $true
    }
    $hasStore = ($null -ne $dockerCfg.PSObject.Properties['credsStore'] -and -not [string]::IsNullOrWhiteSpace($dockerCfg.credsStore))
    $hasHelper = ($null -ne $dockerCfg.PSObject.Properties['credHelpers'] -and $null -ne $dockerCfg.credHelpers.PSObject.Properties['ghcr.io'])
    if ($hasAuth -or $hasHelper) {
      $ghcrOk = $true
      $ghcrDetail = 'credencial configurada en Docker'
    } elseif ($hasStore) {
      $ghcrOk = $false
      $ghcrDetail = "Docker usa credsStore ($($dockerCfg.credsStore)); confirma sesión con docker login ghcr.io"
    }
  } catch {
    $ghcrDetail = "no se pudo leer $dockerCfgPath"
  }
}
Add-Check $ghcrOk 'Sesión de ghcr.io' $ghcrDetail

# 3. Artefactos y SHA256SUMS.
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
  $lines = Get-Content -Path $shaPath | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
  foreach ($line in $lines) {
    $parts = $line -split '\s+', 2
    if ($parts.Count -ne 2) {
      $artifactsOk = $false
      continue
    }
    $expectedHash = $parts[0].ToLowerInvariant()
    $name = $parts[1].Trim()
    $actualPath = Join-Path $DistDir $name
    if (-not (Test-Path $actualPath)) {
      $artifactsOk = $false
      Add-Check $false "Suma $name" 'archivo ausente'
      continue
    }
    $actualHash = (Get-FileHash -Path $actualPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actualHash -ne $expectedHash) {
      $artifactsOk = $false
      Add-Check $false "Suma $name" 'no coincide con SHA256SUMS'
    }
  }
  if ($artifactsOk) {
    Add-Check $true 'Artefactos y SHA256SUMS' "todos verificados en dist/"
  }
}

# 4. Imagen local con linux/amd64 y linux/arm64.
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$amdOut = & docker image inspect --platform linux/amd64 $ImageTag --format '{{.Os}}/{{.Architecture}}' 2>&1
$amdCode = $LASTEXITCODE
$armOut = & docker image inspect --platform linux/arm64 $ImageTag --format '{{.Os}}/{{.Architecture}}' 2>&1
$armCode = $LASTEXITCODE
$ErrorActionPreference = $prevEap
$amdText = ($amdOut -join '').Trim()
$armText = ($armOut -join '').Trim()
$imgPlatformsOk = ($amdCode -eq 0 -and $amdText -eq 'linux/amd64' -and $armCode -eq 0 -and $armText -eq 'linux/arm64')
Add-Check $imgPlatformsOk "Imagen local $ImageTag" $(if ($imgPlatformsOk) { 'presente con linux/amd64 y linux/arm64' } else { 'falta la imagen local o alguna plataforma' })

# 5. Versión del binario dentro de la imagen.
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$binVerRaw = & docker run --rm $ImageTag version 2>&1
$binVerCode = $LASTEXITCODE
$ErrorActionPreference = $prevEap
$binVerLine = $binVerRaw | Select-Object -First 1
$binVer = if ($null -ne $binVerLine) { $binVerLine.ToString().Trim() } else { '' }
$verOk = ($binVerCode -eq 0 -and $binVer -eq $Version)
Add-Check $verOk 'Versión del binario en la imagen' $(if ($verOk) { $binVer } else { "obtenida '$binVer', esperada '$Version'" })

# 6. PR hacia main y checks de CI (distinguiendo checks que no se ejecutaron de fallos reales).
$pr = $null
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$prJson = & gh pr list --base main --state all --limit 20 --json number,headRefName,headRefOid,state,title,mergeCommit 2>&1
$prCode = $LASTEXITCODE
$ErrorActionPreference = $prevEap
if ($prCode -eq 0) {
  $prs = ($prJson -join "`n") | ConvertFrom-Json
  $pr = $prs | Where-Object { $_.headRefName -match "release/$Version$" } | Select-Object -First 1
}

if ($null -eq $pr) {
  Add-Check $false "PR release/$Version -> main" 'no se encontró PR abierto ni fusionado'
} else {
  $prNum = $pr.number
  $prHeadOid = $pr.headRefOid
  Add-Check $true "PR #$prNum ($($pr.state))" $pr.headRefName

  # Consultar runs y jobs para distinguir "sin pasos / no llegó a ejecutarse" de "falló".
  $repoSlug = (& gh repo view --json nameWithOwner --jq '.nameWithOwner').Trim()
  $runsJson = & gh api "repos/$repoSlug/actions/runs?head_sha=$prHeadOid" 2>&1
  $realFailures = @()
  $notExecuted = @()
  $passedRuns = 0

  if ($LASTEXITCODE -eq 0) {
    $runsResp = ($runsJson -join "`n") | ConvertFrom-Json
    foreach ($run in $runsResp.workflow_runs) {
      $jobsJson = & gh api "repos/$repoSlug/actions/runs/$($run.id)/jobs" 2>&1
      if ($LASTEXITCODE -ne 0) { continue }
      $jobsResp = ($jobsJson -join "`n") | ConvertFrom-Json
      foreach ($job in $jobsResp.jobs) {
        $stepCount = if ($null -eq $job.steps) { 0 } else { @($job.steps).Count }
        if ($job.conclusion -eq 'success') {
          $passedRuns++
        } elseif ($stepCount -eq 0) {
          # Trabajo sin pasos: GitHub Actions no llegó a arrancarlo.
          $notExecuted += "$($job.name) ($($job.conclusion))"
        } else {
          $realFailures += "$($job.name) ($($job.conclusion))"
        }
      }
    }
  }

  if ($realFailures.Count -gt 0) {
    # Un check que se ejecutó y falló nunca se puede saltar.
    Add-Check $false 'Checks de CI' ("fallaron tras ejecutarse: " + ($realFailures -join ', '))
  } elseif ($notExecuted.Count -gt 0 -or $passedRuns -eq 0) {
    if (-not $SinCI) {
      $reason = if ($notExecuted.Count -gt 0) { "no se ejecutaron: " + ($notExecuted -join ', ') } else { 'sin checks ejecutados' }
      Add-Check $false 'Checks de CI' "$reason (usa -SinCI solo con dist/verificacion.json válido)"
    } else {
      $verJsonPath = Join-Path $DistDir 'verificacion.json'
      if (-not (Test-Path $verJsonPath)) {
        Add-Check $false 'Verificación local (-SinCI)' 'falta dist/verificacion.json'
      } else {
        $verData = Get-Content -Raw -Path $verJsonPath | ConvertFrom-Json
        $badSteps = @($verData.steps | Where-Object { $_.status -ne 'ok' })
        $sameCommit = ($verData.commit -eq $prHeadOid)
        if (-not $sameCommit) {
          Add-Check $false 'Verificación local (-SinCI)' "commit en verificacion.json ($($verData.commit)) distinto del PR ($prHeadOid)"
        } elseif ($badSteps.Count -gt 0 -or @($verData.steps).Count -lt 4) {
          Add-Check $false 'Verificación local (-SinCI)' 'verificacion.json incompleto o con pasos fallidos'
        } else {
          Add-Check $true 'Verificación local (-SinCI)' "todos los pasos ok para $prHeadOid"
        }
      }
    }
  } else {
    Add-Check $true 'Checks de CI' "$passedRuns trabajo(s) en verde"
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
  Write-Host "  2. Crear y subir tag anotado $Version en origin/main (si no existe)"
  Write-Host "  3. Crear GitHub Release $Version con los artefactos de dist/ (si no existe)"
  Write-Host "  4. Subir imagen multiarquitectura $ImageTag a ghcr.io"
  Write-Host "  5. Back-merge de origin/main hacia develop y push (si develop está detrás)"
  if ($errors.Count -gt 0) {
    exit 1
  }
  exit 0
}

if ($errors.Count -gt 0) {
  throw ("No se puede publicar $Version hasta resolver:`n- " + ($errors -join "`n- "))
}

# Ejecución real (G1 aprobada explícitamente con -Aprobado).
# 1. Fusión del PR.
if ($pr.state -eq 'OPEN') {
  Write-Host "1/5 Fusionando PR #$($pr.number)..."
  & gh pr merge $pr.number --merge --subject "release: $Version"
  if ($LASTEXITCODE -ne 0) { throw "No se pudo fusionar el PR #$($pr.number)." }
} else {
  Write-Host "1/5 PR #$($pr.number) ya está fusionado; se omite."
}

# 2. Tag anotado en origin/main.
Write-Host "2/5 Comprobando/creando tag $Version..."
Assert-GitGuard -Path $RepoRoot
& git -C $RepoRoot fetch origin --tags
if ($LASTEXITCODE -ne 0) { throw 'git fetch origin --tags falló.' }

$remoteTag = (& git -C $RepoRoot ls-remote --tags origin "refs/tags/$Version")
if ([string]::IsNullOrWhiteSpace(($remoteTag -join ''))) {
  $localTag = (& git -C $RepoRoot tag -l $Version)
  if ([string]::IsNullOrWhiteSpace(($localTag -join ''))) {
    & git -C $RepoRoot tag -a $Version origin/main -m "Release $Version"
    if ($LASTEXITCODE -ne 0) { throw "No se pudo crear el tag $Version." }
  }
  & git -C $RepoRoot push origin $Version
  if ($LASTEXITCODE -ne 0) { throw "No se pudo subir el tag $Version." }
} else {
  Write-Host "    Tag $Version ya existe en origin; se omite."
}

# 3. GitHub Release con artefactos.
Write-Host "3/5 Comprobando/creando GitHub Release $Version..."
& gh release view $Version *> $null
if ($LASTEXITCODE -ne 0) {
  $assetPaths = $ExpectedArtifacts | ForEach-Object { Join-Path $DistDir $_ }
  & gh release create $Version @assetPaths --title "HeraldMesh $Version" --notes "Release $Version de HeraldMesh."
  if ($LASTEXITCODE -ne 0) { throw "No se pudo crear el GitHub Release $Version." }
} else {
  Write-Host "    GitHub Release $Version ya existe; se omite."
}

# 4. Subida de la imagen a ghcr.io.
Write-Host "4/5 Subiendo imagen $ImageTag a ghcr.io..."
& docker push $ImageTag
if ($LASTEXITCODE -ne 0) { throw "No se pudo subir la imagen $ImageTag." }

# 5. Back-merge de origin/main hacia develop.
Write-Host "5/5 Sincronizando origin/main hacia develop..."
Assert-GitGuard -Path $RepoRoot -ExpectedBranch 'develop'
& git -C $RepoRoot merge-base --is-ancestor origin/main develop
if ($LASTEXITCODE -ne 0) {
  & git -C $RepoRoot merge --no-ff origin/main -m "chore: sincronizar release $Version hacia develop"
  if ($LASTEXITCODE -ne 0) { throw 'El back-merge hacia develop falló.' }
  & git -C $RepoRoot push origin develop
  if ($LASTEXITCODE -ne 0) { throw 'No se pudo hacer push de develop.' }
} else {
  Write-Host '    develop ya contiene origin/main; se omite.'
}

Write-Host "Publicación de $Version completada."
