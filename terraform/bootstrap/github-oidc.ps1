#requires -Version 7
<#
.SYNOPSIS
  One-time, idempotent bootstrap of the identity GitHub Actions uses to reach Azure (OIDC, no secrets).

  Creates a user-assigned managed identity with federated credentials for this repository:
  (subjects use the repository's OIDC sub-claim prefix, e.g. GitHub's immutable "repo:owner@id/repo@id"):
    - pull_request          : terraform plan, PR image builds
    - ref:refs/heads/main   : build + push images to ACR, terraform plan on main
    - environment:<env>     : terraform apply (the GitHub environment carries the human approval gate)

  and grants it:
    - Owner on the subscription, with a condition: it cannot assign or remove Owner,
      User Access Administrator or Role Based Access Control Administrator
    - Storage Blob Data Contributor on the Terraform state account
    - Microsoft Graph application permissions: Application.ReadWrite.OwnedBy (the ops-portal and Grafana
      apps list it as owner through Terraform), Application.Read.All, Group.Read.All
      (granting these needs Privileged Role Administrator or Global Administrator)

  Terraform then adds it as Key Vault Secrets Officer, AcrPush and Entra app owner
  (ci_principal_ids in the TF_VARS secret / azd env AKS_CI_PRINCIPAL_IDS). Finally it stores the identity's IDs
  as GitHub repository secrets (masked in the logs of a public repository) and ACR_NAME as a variable.
  terraform.yml also needs the secrets TF_VARS and TF_BACKEND_CONFIG: see README.md "CI/CD".

.EXAMPLE
  ./terraform/bootstrap/github-oidc.ps1 -Subscription <subscription> -Prefix <project> -Repository <owner>/<repo>
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory)][string]$Subscription,
  [string]$Prefix       = 'smartaks',
  [Parameter(Mandatory)][string]$Repository,
  [string[]]$Environments = @('dev'),
  [string]$AcrName      = ''
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

az account set --subscription $Subscription | Out-Null
$subId    = az account show --query id -o tsv
$tenantId = az account show --query tenantId -o tsv
$suffix   = $subId.Replace('-', '').Substring(0, 6)
$rg       = "rg-$Prefix-shared"
$sa       = "st${Prefix}tf$suffix"
$name     = "id-$Prefix-github"

Write-Host "Identity        : $name ($rg)"
$location = az group show -n $rg --query location -o tsv
az identity create -n $name -g $rg -l $location --tags project=intelligent-aks purpose=github-oidc -o none
$clientId    = az identity show -n $name -g $rg --query clientId -o tsv
$principalId = az identity show -n $name -g $rg --query principalId -o tsv

# --- federated credentials -------------------------------------------------
# GitHub's subject prefix: "repo:owner/repo", or with immutable subjects "repo:owner@<id>/repo@<id>"
$sub = gh api "repos/$Repository/actions/oidc/customization/sub" | ConvertFrom-Json
$claimPrefix = $sub.sub_claim_prefix ? $sub.sub_claim_prefix : "repo:$Repository"
$subjects = [ordered]@{ 'github-pull-request' = "${claimPrefix}:pull_request"; 'github-main' = "${claimPrefix}:ref:refs/heads/main" }
foreach ($e in $Environments) { $subjects["github-env-$e"] = "${claimPrefix}:environment:$e" }
$existing = @{}
az identity federated-credential list --identity-name $name -g $rg -o json | ConvertFrom-Json | ForEach-Object { $existing[$_.name] = $_.subject }
foreach ($fic in $subjects.GetEnumerator()) {
  if ($existing[$fic.Key] -ne $fic.Value) {
    $verb = $existing.ContainsKey($fic.Key) ? 'update' : 'create'
    Write-Host "Federated cred  : $verb $($fic.Key) -> $($fic.Value)"
    az identity federated-credential $verb --identity-name $name -g $rg -n $fic.Key `
      --issuer 'https://token.actions.githubusercontent.com' --subject $fic.Value `
      --audiences 'api://AzureADTokenExchange' -o none
  }
}

# --- Azure RBAC ---------------------------------------------------------------
# Owner (Terraform creates role assignments) but never hands out the privileged admin roles itself.
$privileged = '8e3af657-a8ff-443c-a75c-2fe8c4bcb635, 18d7d88d-d35e-4fb5-a5c3-7773c20a72d9, f58310d9-a9f6-439a-9e8d-f62e7b41a168'
$condition = "((!(ActionMatches{'Microsoft.Authorization/roleAssignments/write'})) OR (@Request[Microsoft.Authorization/roleAssignments:RoleDefinitionId] ForAnyOfAllValues:GuidNotEquals {$privileged})) AND ((!(ActionMatches{'Microsoft.Authorization/roleAssignments/delete'})) OR (@Resource[Microsoft.Authorization/roleAssignments:RoleDefinitionId] ForAnyOfAllValues:GuidNotEquals {$privileged}))"
# az.cmd goes through cmd.exe, which mangles parentheses and pipes: role assignments (with the
# condition) are created through ARM REST with a JSON body file instead.
$roleIds = @{ 'Owner' = '8e3af657-a8ff-443c-a75c-2fe8c4bcb635'; 'Storage Blob Data Contributor' = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe' }
function Grant([string]$role, [string]$scope, [string]$cond = '') {
  $have = az role assignment list --assignee $principalId --role $role --scope $scope --query '[].id' -o tsv
  if (-not $have) {
    Write-Host "Role            : $role on $scope"
    $props = @{ roleDefinitionId = "/subscriptions/$subId/providers/Microsoft.Authorization/roleDefinitions/$($roleIds[$role])"
                principalId = $principalId; principalType = 'ServicePrincipal' }
    if ($cond) { $props.condition = $cond; $props.conditionVersion = '2.0' }
    $tmp = New-TemporaryFile
    Set-Content $tmp (@{ properties = $props } | ConvertTo-Json -Compress)
    $url = "https://management.azure.com$scope/providers/Microsoft.Authorization/roleAssignments/$([guid]::NewGuid())?api-version=2022-04-01"
    try {
      for ($i = 0; ; $i++) {   # a new identity takes a moment to replicate
        try { az rest --method PUT --url $url --body "@$tmp" --headers 'Content-Type=application/json' -o none; break }
        catch { if ($i -ge 5) { throw }; Start-Sleep -Seconds 15 }
      }
    } finally { Remove-Item $tmp }
  }
}
Grant 'Owner' "/subscriptions/$subId" $condition
Grant 'Storage Blob Data Contributor' (az storage account show -n $sa -g $rg --query id -o tsv)

# --- Microsoft Graph application permissions ---------------------------------
$graphSp = az ad sp show --id '00000003-0000-0000-c000-000000000000' --query id -o tsv
$roles = @{
  'Application.ReadWrite.OwnedBy' = '18a4783c-866b-4cc7-a460-3d5e5662c884'
  'Application.Read.All'          = '9a5d68dd-52b0-4cc2-bd40-abcf44ac3a30'
  'Group.Read.All'                = '5b567255-7703-4780-807c-7be8301ae99b'
}
$assigned = az rest --method GET --url "https://graph.microsoft.com/v1.0/servicePrincipals/$principalId/appRoleAssignments" --query 'value[].appRoleId' -o tsv
foreach ($r in $roles.GetEnumerator()) {
  if ($assigned -notcontains $r.Value) {
    Write-Host "Graph           : $($r.Key)"
    $body = @{ principalId = $principalId; resourceId = $graphSp; appRoleId = $r.Value } | ConvertTo-Json -Compress
    $tmp = New-TemporaryFile; Set-Content $tmp $body
    az rest --method POST --url "https://graph.microsoft.com/v1.0/servicePrincipals/$principalId/appRoleAssignments" `
      --headers 'Content-Type=application/json' --body "@$tmp" -o none
    Remove-Item $tmp
  }
}

# --- GitHub repository secrets ----------------------------------------------
# Identifiers rather than credentials, but secrets get masked in the logs of a public repository.
# Values go through stdin, never the command line.
if (-not $AcrName) { $AcrName = (az acr list --query '[].name' -o tsv) | Where-Object { $_ -like "acr$Prefix*" } | Select-Object -First 1 }
$clientId | gh secret set AZURE_CLIENT_ID       --repo $Repository
$tenantId | gh secret set AZURE_TENANT_ID       --repo $Repository
$subId    | gh secret set AZURE_SUBSCRIPTION_ID --repo $Repository
if ($AcrName) { gh variable set ACR_NAME --repo $Repository --body $AcrName }

Write-Host ""
Write-Host "clientId    : $clientId"
Write-Host "principalId : $principalId   <- add to ci_principal_ids (TF_VARS secret / AKS_CI_PRINCIPAL_IDS)"
