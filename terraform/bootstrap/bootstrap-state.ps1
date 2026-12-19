#requires -Version 7
<#
.SYNOPSIS
  One-time, idempotent bootstrap for resources that must exist BEFORE `terraform init`:
    - Resource group for shared/bootstrap resources
    - Storage account + container for Terraform remote state (Entra ID auth only, no shared keys)
    - Log Analytics workspace + workspace-based Application Insights that represents the
      "existing" App Insights the web apps report to (referenced by modules/monitoring as a data source)

.EXAMPLE
  ./terraform/bootstrap/bootstrap-state.ps1 -Subscription <subscription> -Location swedencentral -Prefix <project>
  (azd up runs it from the preprovision hook)
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory)][string]$Subscription,
  [string]$Location     = 'swedencentral',
  [string]$Prefix       = 'smartaks',
  # Object IDs (users / service principals) that also need state access, e.g. the GitHub OIDC SP.
  [string[]]$ExtraStateContributors = @()
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

az account set --subscription $Subscription | Out-Null
$subId  = az account show --query id -o tsv
$suffix = $subId.Replace('-', '').Substring(0, 6)

$rg        = "rg-$Prefix-shared"
$sa        = "st${Prefix}tf$suffix"           # <= 24 chars, lowercase alnum
$container = 'tfstate'
$law       = "log-$Prefix-shared"
$appi      = "appi-$Prefix-web"

Write-Host "Resource group  : $rg ($Location)"
az group create -n $rg -l $Location --tags project=intelligent-aks purpose=bootstrap -o none

Write-Host "State storage   : $sa/$container"
az storage account create -n $sa -g $rg -l $Location `
  --sku Standard_ZRS --kind StorageV2 `
  --min-tls-version TLS1_2 --https-only true `
  --allow-blob-public-access false --allow-shared-key-access false `
  --tags project=intelligent-aks purpose=tfstate -o none
az storage account blob-service-properties update -n $sa -g $rg `
  --enable-versioning true --enable-delete-retention true --delete-retention-days 30 `
  --enable-container-delete-retention true --container-delete-retention-days 30 -o none

$saId = az storage account show -n $sa -g $rg --query id -o tsv
$me   = az ad signed-in-user show --query id -o tsv
foreach ($principal in @($me) + $ExtraStateContributors) {
  $exists = az role assignment list --assignee $principal --scope $saId `
    --role 'Storage Blob Data Contributor' --query '[].id' -o tsv
  if (-not $exists) {
    az role assignment create --assignee-object-id $principal --assignee-principal-type `
      ($principal -eq $me ? 'User' : 'ServicePrincipal') `
      --role 'Storage Blob Data Contributor' --scope $saId -o none
    Write-Host "  granted Storage Blob Data Contributor to $principal"
  }
}

# Data-plane RBAC can take a minute to propagate; retry container creation.
for ($i = 1; $i -le 10; $i++) {
  try {
    az storage container create -n $container --account-name $sa --auth-mode login -o none 2>$null
    break
  } catch {
    if ($i -eq 10) { throw }
    Write-Host "  waiting for RBAC propagation ($i/10)..."; Start-Sleep -Seconds 15
  }
}

Write-Host "App Insights    : $appi (workspace $law)"
az extension add --name application-insights --upgrade --only-show-errors -o none
az monitor log-analytics workspace create -g $rg -n $law -l $Location --retention-time 30 -o none
$lawId = az monitor log-analytics workspace show -g $rg -n $law --query id -o tsv
az monitor app-insights component create -a $appi -g $rg -l $Location `
  --kind web --application-type web --workspace $lawId -o none

Write-Host ''
Write-Host 'Bootstrap complete. Values used by terraform/:'
Write-Host "  backend: resource_group_name=$rg storage_account_name=$sa container_name=$container"
Write-Host "  tfvars : app_insights_name=$appi app_insights_resource_group=$rg"
