#requires -Version 7
<#
.SYNOPSIS
  PRIVATE repositories only (gitops.repo_url ssh://...). A public repository needs no key: Flux reads it over https://.
  Creates (or rotates) the read-only GitHub deploy key Flux uses to pull the repo.
  - Generates an ed25519 key pair in a temp folder
  - Registers the public key as a READ-ONLY deploy key on the GitHub repo (gh CLI)
  - Stores the private key in Key Vault (secret 'flux-git-ssh-key'); Terraform reads it from there
  - Deletes the local key files
  Run after a first `terraform apply` with gitops = null (Key Vault must exist), then apply again with the ssh:// URL.

.EXAMPLE
  ./terraform/bootstrap/flux-deploy-key.ps1 -Repo <owner>/<repo> -KeyVault <key vault name>
#>
[CmdletBinding()]
param(
  [Parameter(Mandatory)][string]$Repo,
  [Parameter(Mandatory)][string]$KeyVault,
  [string]$SecretName = 'flux-git-ssh-key',
  [string]$Title      = 'flux-aks-smartaks'
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

$tmp = Join-Path ([IO.Path]::GetTempPath()) ("flux-key-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
  $keyFile = Join-Path $tmp 'id_ed25519'
  # PowerShell 7.3+ passes '' as a real empty argument => no passphrase (Flux can't use one)
  ssh-keygen -t ed25519 -N '' -C $Title -f $keyFile -q

  # Remove an existing key with the same title (rotation), then add the new one read-only.
  $existing = gh repo deploy-key list --repo $Repo --json id,title --jq ".[] | select(.title==\`"$Title\`") | .id"
  foreach ($id in ($existing -split "`n" | Where-Object { $_ })) {
    gh repo deploy-key delete $id --repo $Repo | Out-Null
    Write-Host "Removed old deploy key $id"
  }
  gh repo deploy-key add "$keyFile.pub" --repo $Repo --title $Title | Out-Null
  Write-Host "Added read-only deploy key '$Title' to $Repo"

  az keyvault secret set --vault-name $KeyVault --name $SecretName --file $keyFile `
    --content-type 'application/x-pem-file' -o none
  Write-Host "Stored private key in Key Vault $KeyVault/$SecretName"
}
finally {
  Remove-Item -Recurse -Force $tmp
}
