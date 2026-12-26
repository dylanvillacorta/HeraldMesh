#Requires -Version 5.1
<#
.SYNOPSIS
  Publica en producción un release ya construido con scripts/release.ps1.
.DESCRIPTION
  Sin -Aprobado solo comprueba y enseña lo que haría; no escribe en ningún sitio.
  Con -Aprobado ejecuta en orden:
    1. Fusión del PR release/<Version> -> main
    2. Tag anotado <Version> en el commit de fusión del PR
    3. GitHub Release con los artefactos de dist/ y las notas de docs/notas/<Version>.md
    4. Subida de la imagen multiarquitectura a ghcr.io
    5. Back-merge de origin/main hacia develop, en el worktree que tenga develop
  Solo publica si dist/release.json, la etiqueta revision de la imagen, dist/verificacion.json y la cabeza del PR
  son el mismo commit. No construye nada, nunca fuerza un push y es reanudable tras un corte.
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [ValidatePattern('^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$', Options = 'None')]
  [string]$Version,
  [switch]$Aprobado,
  [switch]$SinCI
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$DistDir = Join-Path $RepoRoot 'dist'
$Owner = 'dylanvillacorta'
$ExpectedRepo = "$Owner/heraldmesh"
$ImageTag = "ghcr.io/$ExpectedRepo`:$Version"
$NotesRel = "docs/notas/$Version.md"
$NotesPath = Join-Path $RepoRoot $NotesRel
$ReleaseTitle = "HeraldMesh $Version"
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
    # En 5.1 una línea vacía de stderr llega como el nombre de la excepción.
    Output = (($out | ForEach-Object { $_.ToString() -replace '^System\.Management\.Automation\.RemoteException$', '' }) -join "`n").Trim()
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

function Invoke-Git {
  param([Parameter(Mandatory)][string]$Path, [Parameter(Mandatory)][string[]]$Arguments)
  return Invoke-Native -Command 'git' -Arguments (@('-C', $Path) + $Arguments)
}

# Devuelve el commit de una rama de origin sin escribir nada en el repositorio local (no usa fetch).
function Get-RemoteBranchOid {
  param([Parameter(Mandatory)][string]$Branch)
  $res = Invoke-Git $RepoRoot @('ls-remote', 'origin', "refs/heads/$Branch")
  if ($res.Code -ne 0) { throw "git ls-remote origin falló: $($res.Output)" }
  if ($res.Output -match "(?m)^([0-9a-f]{40})\s+refs/heads/$([regex]::Escape($Branch))\s*$") { return $matches[1] }
  return ''
}

function Get-RemoteTag {
  $res = Invoke-Git $RepoRoot @('ls-remote', 'origin', "refs/tags/$Version", "refs/tags/$Version^{}")
  if ($res.Code -ne 0) { throw "git ls-remote origin falló: $($res.Output)" }
  $obj = ''
  $peeled = ''
  foreach ($line in ($res.Output -split "`n")) {
    if ($line -match '^([0-9a-f]{40})\s+(\S+)\s*$') {
      if ($matches[2] -ceq "refs/tags/$Version") { $obj = $matches[1] }
      elseif ($matches[2] -ceq "refs/tags/$Version^{}") { $peeled = $matches[1] }
    }
  }
  return [PSCustomObject]@{ Exists = ($obj -ne ''); Target = $peeled }
}

# $null si no hay tag local; Target vacío si el tag no es anotado.
function Get-LocalTag {
  $type = Invoke-Git $RepoRoot @('cat-file', '-t', "refs/tags/$Version")
  if ($type.Code -ne 0) { return $null }
  if ($type.Output -ne 'tag') { return [PSCustomObject]@{ Target = '' } }
  $target = Invoke-Git $RepoRoot @('rev-parse', "refs/tags/$Version^{commit}")
  return [PSCustomObject]@{ Target = $target.Output }
}

# $null si el release no existe. Cualquier otro error detiene: no se adivina el estado.
function Get-Release {
  $res = Invoke-Native -Command 'gh' -Arguments @('release', 'view', $Version, '--json', 'isDraft,assets,name,body')
  if ($res.Code -ne 0) {
    if ($res.Output -match 'release not found') { return $null }
    throw "No se pudo consultar el GitHub Release ${Version}: $($res.Output)"
  }
  return ($res.Output | ConvertFrom-Json)
}

function ConvertTo-NormalText {
  param([string]$Text)
  return ($Text -replace "`r`n", "`n").Trim()
}

# Lista las diferencias entre un release existente y lo aprobado; devuelve también los artefactos que faltan.
function Compare-Release {
  param($Release)
  $problems = New-Object System.Collections.Generic.List[string]
  if ([string](Get-PropValue $Release 'name') -cne $ReleaseTitle) { $problems.Add("el título no es '$ReleaseTitle'") }
  $body = ConvertTo-NormalText ([string](Get-PropValue $Release 'body'))
  if ((Test-Path $NotesPath) -and $body -cne (ConvertTo-NormalText ([System.IO.File]::ReadAllText($NotesPath)))) {
    $problems.Add("las notas no son las de $NotesRel")
  }
  $present = @{}
  foreach ($asset in (ConvertTo-ItemArray (Get-PropValue $Release 'assets'))) {
    $name = [string](Get-PropValue $asset 'name')
    $present[$name] = $true
    if ($ExpectedArtifacts -cnotcontains $name) { $problems.Add("artefacto inesperado: $name"); continue }
    $path = Join-Path $DistDir $name
    if (-not (Test-Path $path)) { continue }
    $local = 'sha256:' + (Get-FileHash -Path $path -Algorithm SHA256).Hash.ToLowerInvariant()
    $remote = [string](Get-PropValue $asset 'digest')
    if ($remote -ne $local) { $problems.Add("el artefacto publicado $name no coincide con dist/ (digest '$remote')") }
  }
  return [PSCustomObject]@{
    Problems = $problems
    Missing  = @($ExpectedArtifacts | Where-Object { -not $present.ContainsKey($_) })
  }
}

# Digest publicado de la etiqueta en ghcr.io, o cadena vacía si todavía no existe.
function Get-RemoteImageDigest {
  $res = Invoke-Native -Command 'docker' -Arguments @('buildx', 'imagetools', 'inspect', $ImageTag, '--format', '{{.Manifest.Digest}}')
  if ($res.Code -eq 0 -and $res.Output -match '(?m)^(sha256:[0-9a-f]{64})\s*$') { return $matches[1] }
  if ($res.Code -ne 0 -and $res.Output -match '(?i)not found|manifest unknown|name unknown') { return '' }
  throw "No se pudo consultar $ImageTag en ghcr.io: $($res.Output)"
}

# Credencial de ghcr.io que usará docker push. El secreto nunca se muestra ni se incluye en errores.
function Get-GhcrCredential {
  $configDir = if ($env:DOCKER_CONFIG) { $env:DOCKER_CONFIG } else { Join-Path $env:USERPROFILE '.docker' }
  $configPath = Join-Path $configDir 'config.json'
  if (-not (Test-Path $configPath)) { return $null }
  $cfg = Get-Content -Raw -Path $configPath | ConvertFrom-Json
  $helper = [string](Get-PropValue (Get-PropValue $cfg 'credHelpers') 'ghcr.io')
  if (-not $helper) { $helper = [string](Get-PropValue $cfg 'credsStore') }
  if ($helper) {
    $res = Invoke-Native -Command "docker-credential-$helper" -Arguments @('get') -StdinText 'ghcr.io'
    if ($res.Code -ne 0) { return $null }
    try { $data = $res.Output | ConvertFrom-Json } catch { return $null }
    $secret = [string](Get-PropValue $data 'Secret')
    if (-not $secret) { return $null }
    return [PSCustomObject]@{ Secret = $secret }
  }
  $auth = [string](Get-PropValue (Get-PropValue (Get-PropValue $cfg 'auths') 'ghcr.io') 'auth')
  if (-not $auth) { return $null }
  $pair = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($auth)) -split ':', 2
  if ($pair.Count -ne 2 -or -not $pair[1]) { return $null }
  return [PSCustomObject]@{ Secret = $pair[1] }
}

# Comprueba el permiso de subida sin publicar: pregunta a GitHub qué alcances tiene la credencial de ghcr.io.
function Test-GhcrPushPermission {
  $howTo = "ejecuta: gh auth token | docker login ghcr.io -u $Owner --password-stdin"
  $cred = Get-GhcrCredential
  if ($null -eq $cred) { return [PSCustomObject]@{ Ok = $false; Detail = "sin sesión; $howTo" } }
  $previous = $env:GH_TOKEN
  try {
    $env:GH_TOKEN = $cred.Secret
    $res = Invoke-Native -Command 'gh' -Arguments @('api', '--include', 'user')
  } finally {
    $env:GH_TOKEN = $previous
  }
  if ($res.Code -ne 0) { return [PSCustomObject]@{ Ok = $false; Detail = "GitHub rechaza la credencial; $howTo" } }
  $login = if ($res.Output -match '"login"\s*:\s*"([^"]+)"') { $matches[1] } else { '' }
  $scopes = if ($res.Output -match '(?im)^x-oauth-scopes:[ \t]*([^\r\n]*)') { @($matches[1] -split ',' | ForEach-Object { $_.Trim() }) } else { @() }
  if ($login -ne $Owner) { return [PSCustomObject]@{ Ok = $false; Detail = "la sesión es de '$login', no de '$Owner'; $howTo" } }
  if ($scopes -notcontains 'write:packages') { return [PSCustomObject]@{ Ok = $false; Detail = "la credencial no tiene write:packages; $howTo" } }
  return [PSCustomObject]@{ Ok = $true; Detail = "$login con write:packages" }
}

function Find-DevelopWorktree {
  $res = Invoke-Git $RepoRoot @('worktree', 'list', '--porcelain')
  if ($res.Code -ne 0) { return '' }
  $current = ''
  foreach ($line in ($res.Output -split "`n")) {
    $line = $line.TrimEnd("`r")
    if ($line.StartsWith('worktree ')) { $current = $line.Substring(9) }
    elseif ($line -ceq 'branch refs/heads/develop') { return $current }
  }
  return ''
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

# gh deduce el repositorio de la carpeta actual; ningún programa debe quedarse esperando datos.
$savedEnv = @{}
foreach ($pair in @(@('GIT_TERMINAL_PROMPT', '0'), @('GCM_INTERACTIVE', 'never'), @('GH_PROMPT_DISABLED', '1'), @('GH_REPO', $null))) {
  $savedEnv[$pair[0]] = [Environment]::GetEnvironmentVariable($pair[0])
  [Environment]::SetEnvironmentVariable($pair[0], $pair[1])
}
$savedEncoding = [Console]::OutputEncoding
Push-Location $RepoRoot
try {
# gh y git escriben UTF-8; sin esto PowerShell 5.1 estropea las tildes del título del PR.
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)

$repoSlug = ''
$pr = $null
$prState = ''
$head = ''
$subject = ''
$summary = ''
$mergeOid = ''
$devPath = ''
$remoteTag = $null
$release = $null
$releaseDiff = $null
$remoteDigest = $null
$localImageId = ''

# 1. Sesión de gh y permiso de escritura en el repositorio.
$ghAuth = Invoke-Native -Command 'gh' -Arguments @('auth', 'status')
Add-Check ($ghAuth.Code -eq 0) 'Sesión de GitHub (gh)' $(if ($ghAuth.Code -eq 0) { 'activa' } else { 'no iniciada (ejecuta gh auth login)' })
$repoRes = Invoke-Native -Command 'gh' -Arguments @('repo', 'view', '--json', 'nameWithOwner', '--jq', '.nameWithOwner')
if ($repoRes.Code -eq 0 -and $repoRes.Output -eq $ExpectedRepo) {
  $repoSlug = $repoRes.Output
  $permRes = Invoke-Native -Command 'gh' -Arguments @('api', "repos/$repoSlug", '--jq', '.permissions.push')
  Add-Check ($permRes.Code -eq 0 -and $permRes.Output -eq 'true') 'Permiso de escritura en GitHub' $repoSlug
} else {
  Add-Check $false 'Repositorio' "gh repo view devolvió '$($repoRes.Output)', se esperaba '$ExpectedRepo'"
}

# 2. Sesión de ghcr.io con permiso de subida.
$ghcr = Test-GhcrPushPermission
Add-Check $ghcr.Ok 'Sesión de ghcr.io' $ghcr.Detail

# 3. Artefactos: SHA256SUMS lista exactamente los esperados y todas las sumas coinciden.
$artifactsOk = $true
foreach ($f in $ExpectedArtifacts) {
  if (-not (Test-Path (Join-Path $DistDir $f))) {
    $artifactsOk = $false
    Add-Check $false "Artefacto $f" 'no encontrado en dist/'
  }
}
if ($artifactsOk) {
  $sums = @{}
  foreach ($line in @(Get-Content -Path (Join-Path $DistDir 'SHA256SUMS') | Where-Object { $_.Trim() })) {
    if ($line -notmatch '^([0-9a-fA-F]{64}) [ *](.+)$') {
      $artifactsOk = $false
      Add-Check $false 'SHA256SUMS' "línea con formato inválido: $line"
      continue
    }
    $hash = $matches[1].ToLowerInvariant()
    $name = $matches[2]
    if ($PackageArtifacts -cnotcontains $name -or $sums.ContainsKey($name)) {
      $artifactsOk = $false
      Add-Check $false 'SHA256SUMS' "entrada inesperada o duplicada: $name"
      continue
    }
    $sums[$name] = $hash
  }
  foreach ($name in $PackageArtifacts) {
    if (-not $sums.ContainsKey($name)) {
      $artifactsOk = $false
      Add-Check $false "Suma $name" 'falta entrada en SHA256SUMS'
    } elseif ((Get-FileHash -Path (Join-Path $DistDir $name) -Algorithm SHA256).Hash.ToLowerInvariant() -ne $sums[$name]) {
      $artifactsOk = $false
      Add-Check $false "Suma $name" 'no coincide con SHA256SUMS'
    }
  }
  if ($artifactsOk) { Add-Check $true 'Artefactos y SHA256SUMS' 'completos y correctos' }
}

# 4. dist/release.json: commit e imagen con los que se construyó.
$relCommit = ''
$relImageId = ''
try {
  $relInfo = Get-Content -Raw -Path (Join-Path $DistDir 'release.json') | ConvertFrom-Json
  if ([string](Get-PropValue $relInfo 'version') -cne $Version) { throw "es de la versión '$(Get-PropValue $relInfo 'version')'" }
  $relCommit = [string](Get-PropValue $relInfo 'commit')
  $relImageId = [string](Get-PropValue $relInfo 'image_id')
  if ($relCommit -notmatch '^[0-9a-f]{40}$' -or -not $relImageId) { throw 'le falta el commit o el ID de la imagen' }
  Add-Check $true 'dist/release.json' $relCommit
} catch {
  Add-Check $false 'dist/release.json' "$($_.Exception.Message) (ejecuta scripts/release.ps1)"
}

# 5. Imagen local: dos plataformas, misma construcción y versión del binario.
$revisions = @{}
$imageOk = $true
foreach ($plat in @('linux/amd64', 'linux/arm64')) {
  $res = Invoke-Native -Command 'docker' -Arguments @('image', 'inspect', '--platform', $plat, $ImageTag, '--format', '{{json .}}')
  $info = $null
  if ($res.Code -eq 0) { try { $info = $res.Output | ConvertFrom-Json } catch { $info = $null } }
  if ($null -eq $info -or "$(Get-PropValue $info 'Os')/$(Get-PropValue $info 'Architecture')" -ne $plat) {
    $imageOk = $false
    Add-Check $false "Imagen local $ImageTag" "falta la plataforma $plat"
    continue
  }
  $labels = Get-PropValue (Get-PropValue $info 'Config') 'Labels'
  $revisions[$plat] = [string](Get-PropValue $labels 'org.opencontainers.image.revision')
  if ([string](Get-PropValue $labels 'org.opencontainers.image.version') -cne $Version) {
    $imageOk = $false
    Add-Check $false "Imagen local $ImageTag" "la etiqueta version de $plat no es $Version"
  }
}
if ($imageOk) {
  Add-Check $true "Imagen local $ImageTag" 'linux/amd64 y linux/arm64'
  $idRes = Invoke-Native -Command 'docker' -Arguments @('image', 'inspect', $ImageTag, '--format', '{{.Id}}')
  if ($idRes.Code -eq 0) { $localImageId = $idRes.Output }
  Add-Check ($localImageId -ne '' -and $localImageId -eq $relImageId) 'Imagen de la misma construcción' "local '$localImageId', release.json '$relImageId'"
  $binRes = Invoke-Native -Command 'docker' -Arguments @('run', '--rm', '--pull=never', '--label', 'heraldmesh=true', $ImageTag, 'version')
  Add-Check ($binRes.Code -eq 0 -and $binRes.Output -ceq $Version) 'Versión del binario en la imagen' "'$($binRes.Output)'"
}

# 6. PR hacia main (abierto o fusionado).
$prListRes = Invoke-Native -Command 'gh' -Arguments @('pr', 'list', '--base', 'main', '--state', 'all', '--limit', '100', '--json', 'number,headRefName,baseRefName,headRefOid,state,title,isDraft,mergeCommit')
$branchRegex = '^([^/]+/)?release/' + [regex]::Escape($Version) + '$'
if ($prListRes.Code -ne 0) {
  Add-Check $false "PR release/$Version -> main" "no se pudo consultar gh pr list: $($prListRes.Output)"
} else {
  try {
    $matching = @(foreach ($candidate in (ConvertTo-ItemArray ($prListRes.Output | ConvertFrom-Json))) {
      if ((Get-PropValue $candidate 'baseRefName') -ceq 'main' -and
          (Get-PropValue $candidate 'headRefName') -cmatch $branchRegex -and
          (Get-PropValue $candidate 'state') -in @('OPEN', 'MERGED')) { $candidate }
    })
    if ($matching.Count -eq 1) {
      $pr = $matching[0]
    } elseif ($matching.Count -eq 0) {
      Add-Check $false "PR release/$Version -> main" 'no se encontró PR abierto ni fusionado'
    } else {
      Add-Check $false "PR release/$Version -> main" "múltiples PRs coinciden ($(($matching | ForEach-Object { '#' + $_.number }) -join ', '))"
    }
  } catch {
    Add-Check $false "PR release/$Version -> main" 'respuesta JSON inválida de gh pr list'
  }
}

if ($null -ne $pr) {
  $head = [string](Get-PropValue $pr 'headRefOid')
  $prState = [string](Get-PropValue $pr 'state')
  $mergeOid = [string](Get-PropValue (Get-PropValue $pr 'mergeCommit') 'oid')
  Add-Check (-not [bool](Get-PropValue $pr 'isDraft')) "PR #$($pr.number) ($prState)" "$($pr.headRefName) en $head"

  # Un solo commit: PR, release.json, imagen y verificación.
  Add-Check ($head -ne '' -and $relCommit -eq $head) 'Commit de los artefactos' "release.json '$relCommit', PR '$head'"
  foreach ($plat in @('linux/amd64', 'linux/arm64')) {
    if ($revisions.ContainsKey($plat)) {
      Add-Check ($revisions[$plat] -eq $head) "Commit de la imagen ($plat)" "imagen '$($revisions[$plat])', PR '$head'"
    }
  }
  try {
    $ver = Get-Content -Raw -Path (Join-Path $DistDir 'verificacion.json') | ConvertFrom-Json
    $stepStatus = @{}
    foreach ($step in (ConvertTo-ItemArray (Get-PropValue $ver 'steps'))) {
      $stepName = [string](Get-PropValue $step 'name')
      # Un paso repetido con cualquier resultado malo no puede quedar tapado por otro correcto.
      if (-not $stepStatus.ContainsKey($stepName) -or $stepStatus[$stepName] -eq 'ok') { $stepStatus[$stepName] = [string](Get-PropValue $step 'status') }
    }
    $bad = @($RequiredVerifySteps | Where-Object { -not $stepStatus.ContainsKey($_) -or $stepStatus[$_] -ne 'ok' })
    if ([string](Get-PropValue $ver 'commit') -ne $head) { throw "es del commit '$(Get-PropValue $ver 'commit')', no del PR '$head'" }
    if ($false -ne (Get-PropValue $ver 'dirty')) { throw 'se generó sobre un árbol sucio' }
    if ($bad.Count -gt 0) { throw "pasos ausentes o no correctos: $($bad -join ', ')" }
    Add-Check $true 'Verificación local' "cuatro pasos correctos en $head"
  } catch {
    Add-Check $false 'Verificación local' "$($_.Exception.Message) (ejecuta scripts/verify.ps1)"
  }

  # Título del PR: asunto de la fusión; su resumen va en el tag.
  $subject = [string](Get-PropValue $pr 'title')
  if ($subject -cmatch ('^release: ' + [regex]::Escape($Version) + ' \((.+)\)$')) { $summary = $matches[1] }
  # PowerShell 5.1 estropea las comillas dobles al pasarlas a un programa.
  Add-Check ($summary -ne '' -and -not $subject.Contains('"')) 'Título del PR' "'$subject' (formato: release: $Version (resumen), sin comillas dobles)"

  # Notas: deben existir en el commit publicado y no haber cambiado.
  $inCommit = Invoke-Git $RepoRoot @('cat-file', '-e', "${head}:$NotesRel")
  $unchanged = Invoke-Git $RepoRoot @('diff', '--quiet', $head, '--', $NotesRel)
  $notesOk = (Test-Path $NotesPath) -and $inCommit.Code -eq 0 -and $unchanged.Code -eq 0 -and (ConvertTo-NormalText ([System.IO.File]::ReadAllText($NotesPath))) -ne ''
  Add-Check $notesOk 'Notas del release' "$NotesRel en el commit $head"

  # main debe estar contenido en lo aprobado para que la fusión no añada nada distinto.
  if ($prState -eq 'OPEN') {
    $mainOid = Get-RemoteBranchOid 'main'
    $anc = Invoke-Git $RepoRoot @('merge-base', '--is-ancestor', $mainOid, $head)
    Add-Check ($mainOid -ne '' -and $anc.Code -eq 0) 'main contenido en el PR' "origin/main $mainOid (si falla: git fetch origin e integra main en la rama de release)"
  } else {
    Add-Check ($mergeOid -ne '') 'Commit de fusión del PR' "'$mergeOid'"
  }

  # Consultar runs y jobs; cualquier fallo de API bloquea (nunca se salta con -SinCI).
  if ($repoSlug) {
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
          $runStatus = [string](Get-PropValue -Obj $run -Name 'status')
          if ($runStatus -ne '' -and $runStatus -ne 'completed') { $inProgress.Add("run $runId ($runStatus)") }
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
        $reason = if ($notExecuted.Count -gt 0) { 'no se ejecutaron: ' + ($notExecuted -join ', ') } else { 'sin checks ejecutados' }
        Add-Check ([bool]$SinCI) 'Checks de CI' "$reason$(if ($SinCI) { '; se aceptan por -SinCI' } else { ' (usa -SinCI)' })"
      } else {
        Add-Check $true 'Checks de CI' "$passedRuns trabajo(s) en verde"
      }
    }
  }
}

# 7. Estado de lo ya hecho: si no coincide con lo aprobado, se detiene antes de escribir.
if ($null -ne $pr) {
  $remoteTag = Get-RemoteTag
  if ($remoteTag.Exists) {
    Add-Check ($prState -eq 'MERGED' -and $remoteTag.Target -eq $mergeOid) "Tag $Version en origin" "apunta a '$($remoteTag.Target)', fusión del PR '$mergeOid'"
  }
  $localTag = Get-LocalTag
  if ($null -ne $localTag) {
    Add-Check ($prState -eq 'MERGED' -and $localTag.Target -eq $mergeOid) "Tag $Version local" "apunta a '$($localTag.Target)', fusión del PR '$mergeOid'"
  }
  if ($repoSlug) {
    try {
      $release = Get-Release
      if ($null -ne $release) {
        $releaseDiff = Compare-Release $release
        if (-not $remoteTag.Exists) { $releaseDiff.Problems.Add('existe sin el tag en origin') }
        Add-Check ($releaseDiff.Problems.Count -eq 0) "GitHub Release $Version existente" $(if ($releaseDiff.Problems.Count) { $releaseDiff.Problems -join '; ' } else { 'coincide con lo aprobado' })
      }
    } catch {
      Add-Check $false 'GitHub Release' $_.Exception.Message
    }
  }
}
if ($localImageId) {
  try {
    $remoteDigest = Get-RemoteImageDigest
    if ($remoteDigest) {
      Add-Check ($remoteDigest -eq $localImageId) "Imagen ya publicada" "ghcr.io '$remoteDigest', local '$localImageId'"
    }
  } catch {
    Add-Check $false 'Imagen en ghcr.io' $_.Exception.Message
  }
}

# 8. Vuelta a develop: worktree, limpieza y permiso de push.
$devPath = Find-DevelopWorktree
if (-not $devPath -or -not (Test-Path $devPath)) {
  Add-Check $false 'Worktree de develop' 'ningún worktree tiene la rama develop (git worktree list)'
} else {
  $status = Invoke-Git $devPath @('status', '--porcelain')
  Add-Check ($status.Code -eq 0 -and $status.Output -eq '') 'Worktree de develop limpio' $devPath
  $devOid = Get-RemoteBranchOid 'develop'
  $anc = Invoke-Git $devPath @('merge-base', '--is-ancestor', $devOid, 'HEAD')
  Add-Check ($devOid -ne '' -and $anc.Code -eq 0) 'develop contiene origin/develop' "origin/develop $devOid"
  if ($anc.Code -eq 0) {
    $dry = Invoke-Git $devPath @('push', '--dry-run', 'origin', 'develop')
    Add-Check ($dry.Code -eq 0) 'Permiso de push (simulado)' $(if ($dry.Code -eq 0) { 'origin admite push' } else { $dry.Output })
    $ahead = Invoke-Git $devPath @('log', '--oneline', "$devOid..HEAD")
    if ($ahead.Code -eq 0 -and $ahead.Output) {
      $checks.Add("[AVISO] develop local tiene commits sin subir que se publicarán con la vuelta a develop:`n$($ahead.Output)")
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
  Write-Host 'Modo simulación (falta -Aprobado). No se escribe nada. Con -Aprobado se haría, en orden:'
  Write-Host "  1. Fusionar el PR en main: $(if ($prState -eq 'MERGED') { 'ya hecho' } else { "'$subject', exigiendo la cabeza $head" })"
  Write-Host "  2. Tag anotado $Version en el commit de fusión: $(if ($remoteTag -and $remoteTag.Exists) { 'ya existe' } else { "'Release ${Version}: $summary'" })"
  Write-Host "  3. GitHub Release '$ReleaseTitle' con $($ExpectedArtifacts.Count) artefactos y $NotesRel$(if ($release) { ' (ya existe; solo se completa)' })"
  Write-Host "  4. Subir $ImageTag a ghcr.io$(if ($remoteDigest) { ': ya publicada' })"
  Write-Host "  5. Fusionar origin/main en develop ($devPath) y hacer push"
  if ($errors.Count -gt 0) {
    Write-Host "Hay $($errors.Count) comprobación(es) sin cumplir."
    exit 1
  }
  exit 0
}

if ($errors.Count -gt 0) {
  throw ("No se puede publicar $Version hasta resolver:`n- " + ($errors -join "`n- "))
}

# 1. Fusión del PR exigiendo la cabeza aprobada.
if ($prState -eq 'OPEN') {
  Write-Host "1/5 Fusionando PR #$($pr.number) (head $head)..."
  $res = Invoke-Native -Command 'gh' -Arguments @('pr', 'merge', [string]$pr.number, '--merge', '--match-head-commit', $head, '--subject', $subject)
  if ($res.Code -ne 0) { throw "No se pudo fusionar el PR #$($pr.number): $($res.Output)" }
} else {
  Write-Host "1/5 PR #$($pr.number) ya está fusionado; se omite."
}
$res = Invoke-Native -Command 'gh' -Arguments @('pr', 'view', [string]$pr.number, '--json', 'state,mergeCommit')
if ($res.Code -ne 0) { throw "No se pudo consultar el PR #$($pr.number): $($res.Output)" }
$view = $res.Output | ConvertFrom-Json
$mergeOid = [string](Get-PropValue (Get-PropValue $view 'mergeCommit') 'oid')
if ((Get-PropValue $view 'state') -ne 'MERGED' -or -not $mergeOid) {
  throw "El PR #$($pr.number) no quedó fusionado; vuelve a ejecutar cuando lo esté."
}

# 2. Tag anotado en el commit de fusión del PR.
Write-Host "2/5 Tag $Version en $mergeOid..."
Assert-GitGuard -Path $devPath -ExpectedBranch 'develop'
$res = Invoke-Git $devPath @('fetch', 'origin', 'main')
if ($res.Code -ne 0) { throw "git fetch origin main falló: $($res.Output)" }
$parents = Invoke-Git $devPath @('rev-list', '--parents', '-n', '1', $mergeOid)
$parts = @($parents.Output -split ' ')
if ($parents.Code -ne 0 -or $parts.Count -ne 3 -or $parts[2] -ne $head) {
  throw "El commit de fusión $mergeOid no es la fusión de la cabeza aprobada $head."
}
$same = Invoke-Git $devPath @('diff', '--quiet', $head, $mergeOid)
if ($same.Code -ne 0) { throw "El contenido de la fusión $mergeOid difiere del aprobado ($head); no se etiqueta." }
$remoteTag = Get-RemoteTag
if (-not $remoteTag.Exists) {
  $localTag = Get-LocalTag
  if ($null -eq $localTag) {
    $res = Invoke-Git $devPath @('tag', '-a', $Version, $mergeOid, '-m', "Release ${Version}: $summary")
    if ($res.Code -ne 0) { throw "No se pudo crear el tag ${Version}: $($res.Output)" }
  } elseif ($localTag.Target -ne $mergeOid) {
    throw "El tag local $Version apunta a '$($localTag.Target)', esperado '$mergeOid'."
  }
  $res = Invoke-Git $devPath @('push', 'origin', "refs/tags/$Version")
  if ($res.Code -ne 0) { throw "No se pudo subir el tag ${Version}: $($res.Output)" }
} elseif ($remoteTag.Target -ne $mergeOid) {
  throw "El tag remoto $Version apunta a '$($remoteTag.Target)', esperado '$mergeOid'."
} else {
  Write-Host '    Ya existe en origin; se omite.'
}

# 3. GitHub Release (un corte puede dejarlo en borrador o sin algún artefacto).
Write-Host "3/5 GitHub Release $Version..."
$release = Get-Release
if ($null -eq $release) {
  $paths = @($ExpectedArtifacts | ForEach-Object { Join-Path $DistDir $_ })
  $res = Invoke-Native -Command 'gh' -Arguments (@('release', 'create', $Version) + $paths + @('--verify-tag', '--title', $ReleaseTitle, '--notes-file', $NotesPath))
  if ($res.Code -ne 0) { throw "No se pudo crear el GitHub Release ${Version}: $($res.Output)" }
} else {
  $diff = Compare-Release $release
  if ($diff.Problems.Count -gt 0) { throw "El GitHub Release $Version no coincide: $($diff.Problems -join '; ')" }
  if ($diff.Missing.Count -gt 0) {
    Write-Host "    Subiendo artefactos que faltan: $($diff.Missing -join ', ')"
    $paths = @($diff.Missing | ForEach-Object { Join-Path $DistDir $_ })
    $res = Invoke-Native -Command 'gh' -Arguments (@('release', 'upload', $Version) + $paths)
    if ($res.Code -ne 0) { throw "No se pudieron subir los artefactos: $($res.Output)" }
  }
  if ([bool](Get-PropValue $release 'isDraft')) {
    $res = Invoke-Native -Command 'gh' -Arguments @('release', 'edit', $Version, '--draft=false')
    if ($res.Code -ne 0) { throw "No se pudo publicar el borrador ${Version}: $($res.Output)" }
  }
}

# 4. Imagen.
Write-Host "4/5 Imagen $ImageTag..."
$remoteDigest = Get-RemoteImageDigest
if (-not $remoteDigest) {
  $res = Invoke-Native -Command 'docker' -Arguments @('push', $ImageTag)
  if ($res.Code -ne 0) { throw "No se pudo subir la imagen ${ImageTag}: $($res.Output)" }
  $remoteDigest = Get-RemoteImageDigest
}
if ($remoteDigest -ne $localImageId) {
  throw "La imagen publicada ('$remoteDigest') no es la aprobada ('$localImageId')."
}

# 5. Vuelta a develop, en su worktree.
Write-Host "5/5 Vuelta a develop en $devPath..."
Assert-GitGuard -Path $devPath -ExpectedBranch 'develop'
$res = Invoke-Git $devPath @('fetch', 'origin', 'main', 'develop')
if ($res.Code -ne 0) { throw "git fetch falló: $($res.Output)" }
$status = Invoke-Git $devPath @('status', '--porcelain')
if ($status.Code -ne 0 -or $status.Output) { throw "El worktree de develop dejó de estar limpio: $devPath" }
$anc = Invoke-Git $devPath @('merge-base', '--is-ancestor', 'origin/develop', 'HEAD')
if ($anc.Code -ne 0) { throw 'origin/develop avanzó: actualiza develop y vuelve a ejecutar.' }
$anc = Invoke-Git $devPath @('merge-base', '--is-ancestor', 'origin/main', 'HEAD')
if ($anc.Code -ne 0) {
  $res = Invoke-Git $devPath @('merge', '--no-ff', 'origin/main', '-m', "chore: sincronizar release $Version hacia develop")
  if ($res.Code -ne 0) {
    Invoke-Git $devPath @('merge', '--abort') | Out-Null
    throw "La vuelta a develop tiene conflictos o falló: $($res.Output)"
  }
}
# También sube una fusión que un corte dejó solo en local.
$local = Invoke-Git $devPath @('rev-parse', 'HEAD')
if ($local.Output -ne (Get-RemoteBranchOid 'develop')) {
  $res = Invoke-Git $devPath @('push', 'origin', 'develop')
  if ($res.Code -ne 0) { throw "No se pudo hacer push de develop: $($res.Output)" }
}

Write-Host "Publicación de $Version completada."
} finally {
  [Console]::OutputEncoding = $savedEncoding
  Pop-Location
  foreach ($name in $savedEnv.Keys) { [Environment]::SetEnvironmentVariable($name, $savedEnv[$name]) }
}
