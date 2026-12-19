#requires -Version 7
<#
.SYNOPSIS
  azd postprovision hook, after `terraform apply`:
    1. builds the in-cluster agents' images that are missing in ACR (tags pinned in Git);
    2. stores SLACK_WEBHOOK_URL / TEAMS_WEBHOOK_URL in Key Vault when they are set in the azd environment;
    3. waits for Flux to install everything from k8s-base/ (up to 30 minutes);
    4. prints the URLs, and the name servers to delegate when the parent zone is not in Azure.
#>
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$env:AZURE_EXTENSION_USE_DYNAMIC_INSTALL = 'yes_without_prompt'

$tf = Join-Path $PSScriptRoot '..'
function Get-Output([string]$Name) {
  # azd stores Terraform outputs in the environment; fall back to terraform output
  foreach ($n in @($Name, $Name.ToUpperInvariant())) {
    $v = [Environment]::GetEnvironmentVariable($n)
    if ($v) { return $v }
  }
  $json = terraform -chdir="$tf" output -json $Name 2>$null
  if ($json) { return ($json | ConvertFrom-Json) }
  throw "Terraform output '$Name' not found"
}

$zone = $env:DNS_ZONE_NAME
$rg = Get-Output 'resource_group_name'
$aks = Get-Output 'aks_name'
$kv = Get-Output 'key_vault_name'
$acr = (Get-Output 'acr_login_server').Split('.')[0]

Write-Host "== Agent images ($acr)"
& (Join-Path $PSScriptRoot 'build-images.ps1') -Registry $acr -InCluster

if ($env:SLACK_WEBHOOK_URL -or $env:TEAMS_WEBHOOK_URL) {
  Write-Host '== Notification webhooks'
  & (Join-Path $PSScriptRoot 'platform-secrets.ps1') -KeyVault $kv
}

Write-Host '== Waiting for Flux (k8s-base/: ingress, cert-manager, monitoring, the store, the agents)'
$deadline = (Get-Date).AddMinutes(30)
$state = ''
while ((Get-Date) -lt $deadline) {
  try {
    $state = az k8s-configuration flux show -g $rg -c $aks -t managedClusters -n cluster-config `
      --query complianceState -o tsv --only-show-errors 2>$null
  } catch { $state = 'unknown' }
  if ($state -eq 'Compliant') { break }
  Write-Host "  Flux: $state ($(Get-Date -Format HH:mm:ss))"
  Start-Sleep -Seconds 30
}
if ($state -eq 'Compliant') { Write-Host '  Flux: Compliant' } else {
  Write-Warning "Flux is not compliant yet ($state). It keeps reconciling; check with: az k8s-configuration flux show -g $rg -c $aks -t managedClusters -n cluster-config"
}

Write-Host ''
Write-Host '== Deployed'
Write-Host "  Store         https://store.$zone"
Write-Host "  Ops portal    https://ops.$zone        (approvers group members)"
Write-Host "  Grafana       https://grafana.$zone    (Entra sign-in)"
Write-Host "  Store admin   https://admin.$zone      (allow-listed IPs: $env:ADMIN_ALLOWED_CIDRS)"
if (-not $env:DNS_PARENT_ZONE_NAME) {
  $ns = Get-Output 'dns_name_servers'
  Write-Host ''
  Write-Host "  Delegate $zone at your DNS provider (NS records), then certificates are issued within minutes:"
  @($ns) | ForEach-Object { Write-Host "    $_" }
}
Write-Host ''
Write-Host "  Kubernetes:   az aks get-credentials -g $rg -n $aks   (Entra ID; kubelogin)"
Write-Host "  Notifications: azd env set SLACK_WEBHOOK_URL <url>, then azd provision (stored in Key Vault $kv)"
