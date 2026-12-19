#requires -Version 7
<#
.SYNOPSIS
  Seeds platform secrets in Key Vault that must never live in Git, tfvars or Terraform state.
  Idempotent: existing secrets are left untouched unless -Rotate is given.
    grafana-admin-user / grafana-admin-password  -> Grafana admin login (mounted via CSI Secrets Store)
    store-db-* / store-mq-*                      -> AKS Store Demo DocumentDB / RabbitMQ credentials
    ops-portal-cookie-secret                     -> oauth2-proxy session cookie key (ops portal)
    slack-webhook-url / teams-webhook-url        -> agent notifications; set when the
                                                    SLACK_WEBHOOK_URL / TEAMS_WEBHOOK_URL environment
                                                    variables are present (always overwritten then).
                                                    A missing slack-webhook-url gets the placeholder
                                                    'not-configured': the agents mount it and ignore
                                                    anything that is not an https URL.
  Terraform runs it on the first apply (terraform_data.platform_secrets, PLATFORM_SECRETS_KEYVAULT set).
  Key Vault role assignments take a few minutes to apply, so Key Vault calls are retried.

.EXAMPLE
  ./terraform/bootstrap/platform-secrets.ps1 -KeyVault <key vault name>

.EXAMPLE
  $env:SLACK_WEBHOOK_URL = '<incoming webhook URL>'   # never on the command line / in Git
  ./terraform/bootstrap/platform-secrets.ps1 -KeyVault <key vault name>
  Remove-Item Env:SLACK_WEBHOOK_URL
#>
[CmdletBinding()]
param(
  [string]$KeyVault = $env:PLATFORM_SECRETS_KEYVAULT,
  [switch]$Rotate
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
if (-not $KeyVault) { throw 'KeyVault is required (-KeyVault or PLATFORM_SECRETS_KEYVAULT).' }

# Retries a Key Vault call while a fresh role assignment propagates (403 for a few minutes).
function Invoke-Retry([scriptblock]$Call, [int]$Attempts = 24) {
  for ($i = 1; ; $i++) {
    try { return & $Call } catch {
      if ($i -ge $Attempts) { throw }
      Write-Host "  waiting for Key Vault access ($i/$Attempts)..."
      Start-Sleep -Seconds 15
    }
  }
}

function New-StrongPassword([int]$Length = 32) {
  $alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789-_.~'
  $bytes = [System.Security.Cryptography.RandomNumberGenerator]::GetBytes($Length)
  -join ($bytes | ForEach-Object { $alphabet[$_ % $alphabet.Length] })
}

function Set-SecretIfMissing([string]$Name, [scriptblock]$Value) {
  $exists = Invoke-Retry { az keyvault secret list --vault-name $KeyVault --query "[?name=='$Name'].name" -o tsv 2>$null }
  if ($exists -and -not $Rotate) { Write-Host "  $Name exists (kept)"; return }
  # Pass the value via a temp file so it never shows up in the process list
  $tmp = New-TemporaryFile
  try {
    Set-Content -Path $tmp -Value (& $Value) -NoNewline
    Invoke-Retry { az keyvault secret set --vault-name $KeyVault --name $Name --file $tmp -o none 2>$null }
    Write-Host "  $Name set"
  } finally { Remove-Item $tmp -Force }
}

Write-Host "Key Vault $KeyVault"
Set-SecretIfMissing 'grafana-admin-user'     { 'admin' }
Set-SecretIfMissing 'grafana-admin-password' { New-StrongPassword 32 }
# AKS Store Demo (web-apps): DocumentDB + RabbitMQ credentials
Set-SecretIfMissing 'store-db-username'      { 'storeadmin' }
Set-SecretIfMissing 'store-db-password'      { New-StrongPassword 32 }
Set-SecretIfMissing 'store-mq-username'      { 'storemq' }
Set-SecretIfMissing 'store-mq-password'      { New-StrongPassword 32 }
# Ops portal: oauth2-proxy reads the cookie secret from a file; it must be exactly 32 bytes
Set-SecretIfMissing 'ops-portal-cookie-secret' { New-StrongPassword 32 }

# Notification webhooks (Step 11): taken from the environment, never from arguments
foreach ($pair in @(@('SLACK_WEBHOOK_URL', 'slack-webhook-url'), @('TEAMS_WEBHOOK_URL', 'teams-webhook-url'))) {
  $value = [Environment]::GetEnvironmentVariable($pair[0])
  if (-not $value) { continue }
  if ($value -notmatch '^https://') { throw "$($pair[0]) must be an https URL" }
  $tmp = New-TemporaryFile
  try {
    Set-Content -Path $tmp -Value $value.Trim() -NoNewline
    Invoke-Retry { az keyvault secret set --vault-name $KeyVault --name $pair[1] --file $tmp -o none 2>$null }
    Write-Host "  $($pair[1]) set from `$env:$($pair[0])"
  } finally { Remove-Item $tmp -Force }
}

# Placeholder so the CSI volumes and Container Apps that mount it work before a webhook is configured
# (never with -Rotate: that would overwrite a real webhook)
if (-not $env:SLACK_WEBHOOK_URL) {
  $saved = $Rotate; $Rotate = $false
  Set-SecretIfMissing 'slack-webhook-url' { 'not-configured' }
  $Rotate = $saved
}
