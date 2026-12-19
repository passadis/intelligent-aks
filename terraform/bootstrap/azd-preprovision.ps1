#requires -Version 7
<#
.SYNOPSIS
  azd preprovision hook: settles every setting Terraform needs into the azd environment
  (.azure/<env>/.env, git-ignored) and creates the Terraform state storage + App Insights.
  Every value can be preset with `azd env set NAME value`; otherwise the defaults below apply.

  Required (prompted when missing):
    DNS_ZONE_NAME              DNS zone for the public hostnames (store., ops., grafana., admin.<zone>).
                               Terraform creates it as an Azure DNS zone; delegate it from its parent.
  Optional:
    AKS_PROJECT                resource name prefix (lowercase letters/digits, 2-12) - default: the azd env name
    AKS_ENVIRONMENT            dev | staging | prod - default dev
    AKS_KUBERNETES_VERSION     e.g. 1.37 - default: the region's default AKS version
    DNS_PARENT_ZONE_NAME       parent Azure DNS zone to create the NS delegation in (+ DNS_PARENT_ZONE_RESOURCE_GROUP);
                               found automatically when it is in the subscription
    ADMIN_ALLOWED_CIDRS        comma-separated CIDRs for admin.<zone> - default: this machine's public IP
    APPROVERS_GROUP_ID         Entra group allowed to approve - default: Terraform creates one with you in it
    AKS_ADMIN_PRINCIPAL_IDS    comma-separated object IDs of cluster admins - default: you
    AKS_CI_PRINCIPAL_IDS       comma-separated object IDs of CI identities (bootstrap/github-oidc.ps1)
    GITOPS_REPO_URL            Git repository Flux syncs - default: this clone's origin (as https)
    GITOPS_BRANCH              default main
    FOUNDRY_ACCOUNT            Microsoft Foundry account with a Claude deployment (+ FOUNDRY_RESOURCE_GROUP,
                               FOUNDRY_DEPLOYMENT, default claude-opus-5-5); empty = LLM layer off
    RS_STATE_KEY               Terraform state blob name - default <project>-<environment>.tfstate
#>
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

function Get-Setting([string]$Name, [string]$Default = '') {
  $v = [Environment]::GetEnvironmentVariable($Name)
  if ([string]::IsNullOrWhiteSpace($v)) { $Default } else { $v.Trim() }
}
function Set-Setting([string]$Name, [string]$Value) {
  azd env set $Name $Value | Out-Null
  [Environment]::SetEnvironmentVariable($Name, $Value)
}
function ConvertTo-JsonList([string]$Csv) {
  $items = @($Csv.Split(',', [StringSplitOptions]::RemoveEmptyEntries) | ForEach-Object { $_.Trim() } | Where-Object { $_ })
  ConvertTo-Json -InputObject $items -Compress
}
function Read-Required([string]$Name, [string]$Prompt) {
  $v = Get-Setting $Name
  if ($v) { return $v }
  try { $v = (Read-Host $Prompt).Trim() } catch { $v = '' }
  if (-not $v) { throw "$Name is not set. Run: azd env set $Name <value>" }
  return $v
}

# --- subscription / sign-in --------------------------------------------------
$sub = Get-Setting 'AZURE_SUBSCRIPTION_ID'
$loc = Get-Setting 'AZURE_LOCATION'
if (-not $sub -or -not $loc) { throw 'AZURE_SUBSCRIPTION_ID and AZURE_LOCATION must be set (azd prompts for them).' }
try { az account set --subscription $sub 2>$null } catch {
  throw "Azure CLI is not signed in to subscription $sub. Terraform authenticates with the Azure CLI: run 'az login'."
}

# --- naming --------------------------------------------------------------------
$project = Get-Setting 'AKS_PROJECT'
if (-not $project) {
  $project = ((Get-Setting 'AZURE_ENV_NAME' 'aks').ToLowerInvariant() -replace '[^a-z0-9]', '')
  if ($project -notmatch '^[a-z]') { $project = "a$project" }
  $project = $project.Substring(0, [Math]::Min(12, $project.Length))
}
if ($project -notmatch '^[a-z][a-z0-9]{1,11}$') { throw "AKS_PROJECT '$project' must be 2-12 lowercase letters/digits, starting with a letter." }
$environment = Get-Setting 'AKS_ENVIRONMENT' 'dev'
if ($environment -notin 'dev', 'staging', 'prod') { throw "AKS_ENVIRONMENT must be dev, staging or prod (got '$environment')." }
Set-Setting 'AKS_PROJECT' $project
Set-Setting 'AKS_ENVIRONMENT' $environment
$k8s = Get-Setting 'AKS_KUBERNETES_VERSION'
Set-Setting 'AKS_KUBERNETES_VERSION_JSON' ($k8s ? (ConvertTo-Json $k8s -Compress) : 'null')

# --- DNS -----------------------------------------------------------------------
$zone = (Read-Required 'DNS_ZONE_NAME' 'DNS zone for the public hostnames (e.g. aks.example.com)').TrimEnd('.').ToLowerInvariant()
Set-Setting 'DNS_ZONE_NAME' $zone
$parentName = Get-Setting 'DNS_PARENT_ZONE_NAME'
$parentRg = Get-Setting 'DNS_PARENT_ZONE_RESOURCE_GROUP'
if (-not $parentName -and $zone.Contains('.')) {
  # the parent zone in this subscription, if there is one: then Terraform creates the delegation itself
  $candidate = $zone.Substring($zone.IndexOf('.') + 1)
  $found = az network dns zone list --query "[?name=='$candidate'].resourceGroup | [0]" -o tsv 2>$null
  if ($found) { $parentName = $candidate; $parentRg = $found; Write-Host "Parent DNS zone $candidate found (resource group $found): Terraform delegates $zone." }
}
if ($parentName -and $parentRg) {
  Set-Setting 'DNS_PARENT_ZONE_NAME' $parentName
  Set-Setting 'DNS_PARENT_ZONE_RESOURCE_GROUP' $parentRg
  Set-Setting 'DNS_PARENT_ZONE_JSON' (@{ name = $parentName; resource_group_name = $parentRg } | ConvertTo-Json -Compress)
} else {
  Set-Setting 'DNS_PARENT_ZONE_JSON' 'null'
}

# --- identities ------------------------------------------------------------------
$me = ''
try { $me = az ad signed-in-user show --query id -o tsv 2>$null } catch {
  $appId = az account show --query user.name -o tsv
  $me = az ad sp show --id $appId --query id -o tsv
}
$admins = Get-Setting 'AKS_ADMIN_PRINCIPAL_IDS' $me
Set-Setting 'AKS_ADMIN_PRINCIPAL_IDS_JSON' (ConvertTo-JsonList $admins)
Set-Setting 'AKS_CI_PRINCIPAL_IDS_JSON' (ConvertTo-JsonList (Get-Setting 'AKS_CI_PRINCIPAL_IDS'))
Set-Setting 'APPROVERS_GROUP_ID' (Get-Setting 'APPROVERS_GROUP_ID')

# --- admin UI allow-list -----------------------------------------------------------
$cidrs = Get-Setting 'ADMIN_ALLOWED_CIDRS'
if (-not $cidrs) {
  try { $ip = (Invoke-RestMethod -Uri 'https://api.ipify.org' -TimeoutSec 15).ToString().Trim() } catch { $ip = '' }
  if ($ip -notmatch '^\d{1,3}(\.\d{1,3}){3}$') { throw 'Could not detect your public IP. Run: azd env set ADMIN_ALLOWED_CIDRS <ip>/32' }
  $cidrs = "$ip/32"
  Set-Setting 'ADMIN_ALLOWED_CIDRS' $cidrs
  Write-Host "admin.$zone will accept $cidrs only (change with: azd env set ADMIN_ALLOWED_CIDRS ...)"
}
Set-Setting 'ADMIN_ALLOWED_CIDRS_JSON' (ConvertTo-JsonList $cidrs)

# --- GitOps source ---------------------------------------------------------------------
$repo = Get-Setting 'GITOPS_REPO_URL'
if (-not $repo) {
  $origin = (git -C $PSScriptRoot remote get-url origin 2>$null)
  if (-not $origin) { throw 'No git origin found. Run: azd env set GITOPS_REPO_URL https://github.com/<owner>/<repo>.git' }
  $repo = $origin -replace '^git@github\.com:', 'https://github.com/'
  if ($repo -notmatch '\.git$') { $repo = "$repo.git" }
}
Set-Setting 'GITOPS_REPO_URL' $repo
Set-Setting 'GITOPS_BRANCH' (Get-Setting 'GITOPS_BRANCH' 'main')
if ($repo -like 'https://*') { Write-Host "Flux will sync $repo ($(Get-Setting 'GITOPS_BRANCH')). It must be public (or use ssh:// + bootstrap/flux-deploy-key.ps1)." }

# --- LLM (optional) ------------------------------------------------------------------
$foundry = Get-Setting 'FOUNDRY_ACCOUNT'
if ($foundry) {
  $llm = @{
    foundry_account        = $foundry
    foundry_resource_group = (Get-Setting 'FOUNDRY_RESOURCE_GROUP')
    deployment             = (Get-Setting 'FOUNDRY_DEPLOYMENT' 'claude-opus-5-5')
  }
  if (-not $llm.foundry_resource_group) { throw 'FOUNDRY_RESOURCE_GROUP is required with FOUNDRY_ACCOUNT.' }
  Set-Setting 'LLM_JSON' ($llm | ConvertTo-Json -Compress)
} else {
  Set-Setting 'LLM_JSON' '{}'
}

# --- Terraform state + App Insights (bootstrap-state.ps1, idempotent) ----------------------
$suffix = $sub.Replace('-', '').Substring(0, 6)
$sharedRg = "rg-$project-shared"
$account = "st${project}tf$suffix"
$appi = "appi-$project-web"
$ready = $false
try {
  $null = az storage account show -n $account -g $sharedRg --query id -o tsv 2>$null
  $null = az resource show -g $sharedRg -n $appi --resource-type Microsoft.Insights/components --query id -o tsv 2>$null
  $ready = $true
} catch { $ready = $false }
if ($ready) {
  Write-Host "State storage $account and App Insights $appi exist."
} else {
  & (Join-Path $PSScriptRoot 'bootstrap-state.ps1') -Subscription $sub -Location $loc -Prefix $project
}
Set-Setting 'RS_RESOURCE_GROUP' $sharedRg
Set-Setting 'RS_STORAGE_ACCOUNT' $account
Set-Setting 'RS_STATE_KEY' (Get-Setting 'RS_STATE_KEY' "$project-$environment.tfstate")
Set-Setting 'APP_INSIGHTS_NAME' $appi
Set-Setting 'APP_INSIGHTS_RESOURCE_GROUP' $sharedRg

Write-Host "Settings ready: project $project ($environment) in $loc, zone $zone."
