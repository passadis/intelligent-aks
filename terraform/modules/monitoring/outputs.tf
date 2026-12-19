output "log_analytics_workspace_id" {
  value = azurerm_log_analytics_workspace.cluster.id
}

output "log_analytics_workspace_customer_id" {
  value = azurerm_log_analytics_workspace.cluster.workspace_id
}

output "app_insights_id" {
  value = data.azurerm_application_insights.existing.id
}

output "app_insights_app_id" {
  description = "Used by the Deployment Agent to query error-rate / latency baselines."
  value       = data.azurerm_application_insights.existing.app_id
}

output "app_insights_connection_string" {
  value     = data.azurerm_application_insights.existing.connection_string
  sensitive = true
}

output "action_group_ids" {
  value = { for k, ag in azurerm_monitor_action_group.this : k => ag.id }
}

output "azure_monitor_workspace_id" {
  value = azurerm_monitor_workspace.prometheus.id
}

output "azure_monitor_workspace_query_endpoint" {
  value = azurerm_monitor_workspace.prometheus.query_endpoint
}

output "prometheus_remote_write_url" {
  value = local.prometheus_remote_write_url
}

output "prometheus_identity_client_id" {
  value = azurerm_user_assigned_identity.prometheus.client_id
}
