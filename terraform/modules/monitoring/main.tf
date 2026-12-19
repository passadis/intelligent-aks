# ---------------------------------------------------------------------------
# Existing Application Insights (the web apps' telemetry backend). Referenced, never managed here.
# ---------------------------------------------------------------------------
data "azurerm_application_insights" "existing" {
  name                = var.app_insights_name
  resource_group_name = var.app_insights_resource_group
}

# ---------------------------------------------------------------------------
# Log Analytics workspace for the cluster (Container Insights, Defender, control-plane logs)
# ---------------------------------------------------------------------------
resource "azurerm_log_analytics_workspace" "cluster" {
  name                = "log-${var.name_prefix}"
  location            = var.location
  resource_group_name = var.resource_group_name
  sku                 = "PerGB2018"
  retention_in_days   = var.log_retention_days
  daily_quota_gb      = var.log_daily_quota_gb
  tags                = var.tags
}

# ---------------------------------------------------------------------------
# Container Insights: data collection rule + association with the cluster
# (the AKS oms_agent add-on uses managed-identity auth and reads this DCR)
# ---------------------------------------------------------------------------
resource "azurerm_monitor_data_collection_rule" "container_insights" {
  name                = "MSCI-${var.location}-${var.aks_cluster_name}"
  location            = var.location
  resource_group_name = var.resource_group_name
  kind                = "Linux"
  tags                = var.tags

  destinations {
    log_analytics {
      name                  = "ciworkspace"
      workspace_resource_id = azurerm_log_analytics_workspace.cluster.id
    }
  }

  data_flow {
    streams      = ["Microsoft-ContainerInsights-Group-Default"]
    destinations = ["ciworkspace"]
  }

  data_sources {
    extension {
      name           = "ContainerInsightsExtension"
      extension_name = "ContainerInsights"
      streams        = ["Microsoft-ContainerInsights-Group-Default"]
      extension_json = jsonencode({
        dataCollectionSettings = {
          interval               = "1m"
          namespaceFilteringMode = "Exclude"
          namespaces             = ["kube-system", "gatekeeper-system", "azure-arc"]
          enableContainerLogV2   = true
        }
      })
    }
  }
}

resource "azurerm_monitor_data_collection_rule_association" "container_insights" {
  name                    = "ContainerInsightsExtension"
  target_resource_id      = var.aks_cluster_id
  data_collection_rule_id = azurerm_monitor_data_collection_rule.container_insights.id
  description             = "Container Insights for ${var.aks_cluster_name}"
}

# ---------------------------------------------------------------------------
# Diagnostic settings on AKS: API server, audit, controller manager
# ---------------------------------------------------------------------------
resource "azurerm_monitor_diagnostic_setting" "aks" {
  name                           = "diag-${var.aks_cluster_name}"
  target_resource_id             = var.aks_cluster_id
  log_analytics_workspace_id     = azurerm_log_analytics_workspace.cluster.id
  log_analytics_destination_type = "Dedicated" # resource-specific tables (AKSControlPlane, AKSAudit, ...)

  dynamic "enabled_log" {
    for_each = toset(var.aks_diagnostic_log_categories)
    content {
      category = enabled_log.value
    }
  }

  enabled_metric {
    category = "AllMetrics"
  }
}

# ---------------------------------------------------------------------------
# Azure Monitor action groups
#   - ops:      routine operational alerts (agents' FYI notifications, warnings)
#   - critical: page-worthy alerts and human-approval escalations
# Webhook URIs (Slack/Teams) are secrets: pass them via TF_VAR_* in CI, never commit them.
# ---------------------------------------------------------------------------
resource "azurerm_monitor_action_group" "this" {
  for_each = {
    ops      = "aks-ops"
    critical = "aks-crit"
  }

  name                = "ag-${var.name_prefix}-${each.key}"
  resource_group_name = var.resource_group_name
  short_name          = each.value
  tags                = var.tags

  dynamic "email_receiver" {
    for_each = var.alert_emails
    content {
      name                    = "email-${email_receiver.key}"
      email_address           = email_receiver.value
      use_common_alert_schema = true
    }
  }

  dynamic "webhook_receiver" {
    for_each = { for k, v in var.alert_webhooks : k => v if contains(v.severities, each.key) }
    content {
      name                    = webhook_receiver.key
      service_uri             = webhook_receiver.value.uri
      use_common_alert_schema = true
    }
  }
}

# ---------------------------------------------------------------------------
# Long-term metrics: Azure Monitor workspace (managed Prometheus storage).
# In-cluster Prometheus keeps 7 days locally and remote-writes a curated subset here.
# ---------------------------------------------------------------------------
resource "azurerm_monitor_workspace" "prometheus" {
  name                = "amw-${var.name_prefix}"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

# The workspace ships with a managed DCE + DCR; remote-write goes through them.
data "azurerm_monitor_data_collection_endpoint" "prometheus" {
  name                = element(split("/", azurerm_monitor_workspace.prometheus.default_data_collection_endpoint_id), 8)
  resource_group_name = element(split("/", azurerm_monitor_workspace.prometheus.default_data_collection_endpoint_id), 4)
}

data "azurerm_monitor_data_collection_rule" "prometheus" {
  name                = element(split("/", azurerm_monitor_workspace.prometheus.default_data_collection_rule_id), 8)
  resource_group_name = element(split("/", azurerm_monitor_workspace.prometheus.default_data_collection_rule_id), 4)
}

# Workload identity for the Prometheus pods (federated with the AKS OIDC issuer)
resource "azurerm_user_assigned_identity" "prometheus" {
  name                = "id-${var.name_prefix}-prometheus"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_federated_identity_credential" "prometheus" {
  name                      = "aks-prometheus"
  user_assigned_identity_id = azurerm_user_assigned_identity.prometheus.id
  issuer                    = var.aks_oidc_issuer_url
  subject                   = "system:serviceaccount:${var.prometheus_service_account.namespace}:${var.prometheus_service_account.name}"
  audience                  = ["api://AzureADTokenExchange"]
}

resource "azurerm_role_assignment" "prometheus_metrics_publisher" {
  scope                = azurerm_monitor_workspace.prometheus.default_data_collection_rule_id
  role_definition_name = "Monitoring Metrics Publisher"
  principal_id         = azurerm_user_assigned_identity.prometheus.principal_id
  principal_type       = "ServicePrincipal"
}

locals {
  prometheus_remote_write_url = format(
    "%s/dataCollectionRules/%s/streams/Microsoft-PrometheusMetrics/api/v1/write?api-version=2023-04-24",
    data.azurerm_monitor_data_collection_endpoint.prometheus.metrics_ingestion_endpoint,
    data.azurerm_monitor_data_collection_rule.prometheus.immutable_id,
  )
}
