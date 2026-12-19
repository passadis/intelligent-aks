output "id" {
  value = azurerm_kubernetes_cluster.this.id
}

output "name" {
  value = azurerm_kubernetes_cluster.this.name
}

output "node_resource_group" {
  value = azurerm_kubernetes_cluster.this.node_resource_group
}

output "oidc_issuer_url" {
  value = azurerm_kubernetes_cluster.this.oidc_issuer_url
}

output "cluster_identity_principal_id" {
  value = azurerm_kubernetes_cluster.this.identity[0].principal_id
}

output "kubelet_identity" {
  description = "Kubelet managed identity (AcrPull, Key Vault Secrets User)."
  value = {
    object_id                 = azurerm_kubernetes_cluster.this.kubelet_identity[0].object_id
    client_id                 = azurerm_kubernetes_cluster.this.kubelet_identity[0].client_id
    user_assigned_identity_id = azurerm_kubernetes_cluster.this.kubelet_identity[0].user_assigned_identity_id
  }
}

output "key_vault_secrets_provider_identity" {
  description = "Identity created by the CSI Secrets Store add-on."
  value = {
    object_id = azurerm_kubernetes_cluster.this.key_vault_secrets_provider[0].secret_identity[0].object_id
    client_id = azurerm_kubernetes_cluster.this.key_vault_secrets_provider[0].secret_identity[0].client_id
  }
}

output "current_kubernetes_version" {
  value = azurerm_kubernetes_cluster.this.current_kubernetes_version
}

output "flux_configuration_id" {
  value = try(azurerm_kubernetes_flux_configuration.cluster[0].id, null)
}
