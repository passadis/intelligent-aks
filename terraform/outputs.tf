output "resource_group_name" {
  value = azurerm_resource_group.main.name
}

output "aks_name" {
  value = module.aks.name
}

output "aks_node_resource_group" {
  value = module.aks.node_resource_group
}

output "aks_oidc_issuer_url" {
  value = module.aks.oidc_issuer_url
}

output "aks_kubelet_client_id" {
  description = "userAssignedIdentityID for SecretProviderClass objects."
  value       = module.aks.kubelet_identity.client_id
}

output "aks_current_kubernetes_version" {
  value = module.aks.current_kubernetes_version
}

output "subnet_ids" {
  value = module.networking.subnet_ids
}

output "acr_login_server" {
  value = module.acr.login_server
}

output "key_vault_name" {
  value = module.keyvault.name
}

output "key_vault_uri" {
  value = module.keyvault.vault_uri
}

output "tenant_id" {
  value = module.keyvault.tenant_id
}

output "log_analytics_workspace_id" {
  value = module.monitoring.log_analytics_workspace_id
}

output "app_insights_app_id" {
  value = module.monitoring.app_insights_app_id
}

output "action_group_ids" {
  value = module.monitoring.action_group_ids
}

output "dns_zone_name" {
  value = module.dns.zone_name
}

output "dns_name_servers" {
  value = module.dns.name_servers
}

output "ingress_public_ip" {
  value = module.dns.ingress_public_ip
}

output "ingress_public_ip_name" {
  value = module.dns.ingress_public_ip_name
}

output "azure_monitor_workspace_query_endpoint" {
  value = module.monitoring.azure_monitor_workspace_query_endpoint
}

output "prometheus_identity_client_id" {
  value = module.monitoring.prometheus_identity_client_id
}

output "ops_portal_url" {
  value = "https://${local.ops_portal_host}"
}

output "ops_portal_client_id" {
  value = azuread_application.ops_portal.client_id
}

output "deployment_agent_client_id" {
  description = "Workload identity of the Deployment Agent (App Insights reader)"
  value       = azurerm_user_assigned_identity.deployment_agent.client_id
}

output "node_pool_agent_principal_id" {
  description = "Object ID of the Node Pool Agent's managed identity (Kubernetes RBAC subject)."
  value       = azurerm_user_assigned_identity.node_pool_agent.principal_id
}

output "node_pool_agent_app" {
  description = "Container app running the Node Pool Agent."
  value       = azurerm_container_app.node_pool_agent.name
}

output "security_agent_principal_id" {
  description = "Object ID of the security-agent managed identity (Kubernetes RBAC subject)."
  value       = azurerm_user_assigned_identity.security_agent.principal_id
}

output "security_agent_app" {
  description = "Container app running the Security Agent."
  value       = azurerm_container_app.security_agent.name
}

output "orchestrator_agent_principal_id" {
  description = "Object ID of the orchestrator-agent managed identity (Kubernetes RBAC subject)."
  value       = azurerm_user_assigned_identity.orchestrator_agent.principal_id
}

output "orchestrator_agent_app" {
  description = "Container app running the Orchestrator Agent."
  value       = azurerm_container_app.orchestrator_agent.name
}

output "incident_log_table_endpoint" {
  description = "Table Storage endpoint of the orchestrator's incident log (table: incidents)."
  value       = azurerm_storage_account.agents_state.primary_table_endpoint
}
