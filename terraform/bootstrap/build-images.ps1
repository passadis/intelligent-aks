#requires -Version 7
<#
.SYNOPSIS
  Builds agent images in Azure Container Registry (ACR Tasks: no local Docker) for tags that are missing.
  Idempotent: a tag that already exists is skipped, so after the first deployment this is a quick check.

  Which images:
    -Only name:tag,...  exactly these (Terraform passes the Container Apps agents' tags this way)
    -InCluster          the in-cluster agents, with the tags pinned in agents/in-cluster/*/manifests/kustomization.yaml
  Both can also come from the environment (BUILD_IMAGES_REGISTRY, BUILD_IMAGES_ONLY), which is how
  terraform_data.agent_images calls it.
.EXAMPLE
  ./terraform/bootstrap/build-images.ps1 -Registry <acr name> -InCluster
.EXAMPLE
  ./terraform/bootstrap/build-images.ps1 -Registry <acr name> -Only node-pool-agent:abc1234
#>
[CmdletBinding()]
param(
  [string]$Registry = $env:BUILD_IMAGES_REGISTRY,
  [string]$Only = $env:BUILD_IMAGES_ONLY,
  [switch]$InCluster,
  [int]$ThrottleLimit = 4
)
$ErrorActionPreference = 'Stop'
if (-not $Registry) { throw 'Registry is required (-Registry or BUILD_IMAGES_REGISTRY).' }

$agents = (Resolve-Path (Join-Path $PSScriptRoot '../../agents')).Path

$wanted = [ordered]@{}
if ($Only) {
  foreach ($item in $Only.Split(',', [StringSplitOptions]::RemoveEmptyEntries)) {
    $name, $tag = $item.Trim().Split(':', 2)
    if (-not $tag) { throw "expected name:tag, got '$item'" }
    $wanted[$name] = $tag
  }
}
if ($InCluster) {
  foreach ($k in Get-ChildItem (Join-Path $agents 'in-cluster/*/manifests/kustomization.yaml')) {
    $text = Get-Content $k.FullName -Raw
    $m = [regex]::Match($text, '(?m)^\s*-\s*name:\s*(\S+)\s*\n\s*newName:.*\n\s*newTag:\s*"?([^"\s]+)"?')
    if ($m.Success) { $wanted[$m.Groups[1].Value] = $m.Groups[2].Value }
  }
}
if ($wanted.Count -eq 0) { Write-Host 'build-images: nothing to build'; return }

function Get-Dockerfile([string]$Name) {
  foreach ($candidate in @("in-cluster/$Name", "out-of-cluster/$Name", $Name)) {
    $path = Join-Path $agents "$candidate/Dockerfile"
    if (Test-Path $path) { return "$candidate/Dockerfile" }
  }
  throw "no Dockerfile for image '$Name' under agents/"
}

$todo = @()
foreach ($name in $wanted.Keys) {
  $tag = $wanted[$name]
  $tags = @()
  try {
    $tags = az acr repository show-tags -n $Registry --repository $name -o tsv 2>$null
  } catch { $tags = @() }  # repository does not exist yet
  if ($tags -contains $tag) {
    Write-Host "build-images: $name`:$tag exists"
  } else {
    $todo += [pscustomobject]@{ Name = $name; Tag = $tag; Dockerfile = (Get-Dockerfile $name) }
  }
}
if (-not $todo) { return }

Write-Host "build-images: building $($todo.Count) image(s) in $Registry (ACR Tasks, a few minutes each)"
# az streams the build log; on Windows a redirected stdout is cp1252 and non-ASCII log lines crash it
$env:PYTHONIOENCODING = 'utf-8'
$failed = $todo | ForEach-Object -ThrottleLimit $ThrottleLimit -Parallel {
  $img = "$($_.Name):$($_.Tag)"
  Write-Host "  building $img"
  # the build context is agents/: every image copies shared-contracts and the in-cluster framework.
  # az acr build resolves a relative --file against the working directory, not the context: run it from agents/
  Set-Location $using:agents
  $log = az acr build -r $using:Registry -t $img -f $_.Dockerfile . --only-show-errors 2>&1
  if ($LASTEXITCODE -ne 0) {
    $log | Select-Object -Last 40 | ForEach-Object { Write-Host "  [$img] $_" }
    $img
  } else { Write-Host "  built $img" }
}
if ($failed) { throw "build-images: failed: $($failed -join ', ')" }
