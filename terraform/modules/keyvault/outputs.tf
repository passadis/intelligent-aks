output "id" {
  value = azurerm_key_vault.this.id
}

output "name" {
  value = azurerm_key_vault.this.name
}

output "vault_uri" {
  value = azurerm_key_vault.this.vault_uri
}

output "tenant_id" {
  description = "Needed by SecretProviderClass objects."
  value       = azurerm_key_vault.this.tenant_id
}
