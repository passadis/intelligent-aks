data "azurerm_client_config" "current" {}

resource "azurerm_key_vault" "this" {
  name                       = var.name
  location                   = var.location
  resource_group_name        = var.resource_group_name
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  purge_protection_enabled   = var.purge_protection_enabled
  soft_delete_retention_days = var.soft_delete_retention_days

  # Public endpoint stays reachable for Terraform/CI; access is governed by Entra RBAC.
  public_network_access_enabled = true
  network_acls {
    bypass         = "AzureServices"
    default_action = "Allow"
  }

  tags = var.tags
}

# ---------------------------------------------------------------------------
# CSI Secrets Store integration: the AKS kubelet identity (used by SecretProviderClass
# with useVMManagedIdentity=true) can read secrets.
# ---------------------------------------------------------------------------
resource "azurerm_role_assignment" "kubelet_secrets_user" {
  scope                            = azurerm_key_vault.this.id
  role_definition_name             = "Key Vault Secrets User"
  principal_id                     = var.kubelet_object_id
  principal_type                   = "ServicePrincipal"
  skip_service_principal_aad_check = true
}

resource "azurerm_role_assignment" "additional_secrets_users" {
  for_each = var.additional_secrets_user_object_ids

  scope                            = azurerm_key_vault.this.id
  role_definition_name             = "Key Vault Secrets User"
  principal_id                     = each.value
  principal_type                   = "ServicePrincipal"
  skip_service_principal_aad_check = true
}

# Identities that run Terraform (operators, CI) manage secret values.
resource "azurerm_role_assignment" "secrets_officers" {
  for_each = toset(var.secrets_officer_principal_ids)

  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = each.value
}

# ---------------------------------------------------------------------------
# Secrets managed by Terraform. Write-only values: never persisted in Terraform state.
# Bump the *_version to rotate.
# ---------------------------------------------------------------------------
resource "azurerm_key_vault_secret" "app_insights_connection_string" {
  name             = "appinsights-connection-string"
  key_vault_id     = azurerm_key_vault.this.id
  value_wo         = var.app_insights_connection_string
  value_wo_version = var.app_insights_connection_string_version
  content_type     = "text/plain"

  depends_on = [azurerm_role_assignment.secrets_officers]
}
