data "azurerm_client_config" "current" {}

resource "azurerm_kubernetes_cluster" "this" {
  name                = "aks-${var.name_prefix}"
  location            = var.location
  resource_group_name = var.resource_group_name
  dns_prefix          = "aks-${var.name_prefix}"
  node_resource_group = "rg-${var.name_prefix}-aks-nodes"
  kubernetes_version  = var.kubernetes_version
  sku_tier            = var.sku_tier

  automatic_upgrade_channel = "patch"
  node_os_upgrade_channel   = "NodeImage"

  # Identity & auth
  identity {
    type = "SystemAssigned"
  }
  oidc_issuer_enabled       = true
  workload_identity_enabled = true
  local_account_disabled    = true

  role_based_access_control_enabled = true
  azure_active_directory_role_based_access_control {
    azure_rbac_enabled     = true
    tenant_id              = data.azurerm_client_config.current.tenant_id
    admin_group_object_ids = var.admin_group_object_ids
  }

  # Add-ons
  azure_policy_enabled         = true
  image_cleaner_enabled        = true # reduces DiskPressure from stale images
  image_cleaner_interval_hours = 48

  microsoft_defender {
    log_analytics_workspace_id = var.log_analytics_workspace_id
  }

  # Container Insights (the DCR + association live in modules/monitoring)
  oms_agent {
    log_analytics_workspace_id      = var.log_analytics_workspace_id
    msi_auth_for_monitoring_enabled = true
  }

  # CSI Secrets Store driver with the Azure Key Vault provider
  key_vault_secrets_provider {
    secret_rotation_enabled  = true
    secret_rotation_interval = "2m"
  }

  node_provisioning_profile {
    mode = "Manual" # classic cluster autoscaler per node pool, not Node Auto Provisioning
  }

  # Azure CNI Overlay, Cilium dataplane for NetworkPolicy enforcement
  network_profile {
    network_plugin      = "azure"
    network_plugin_mode = "overlay"
    network_data_plane  = "cilium"
    network_policy      = "cilium"
    pod_cidr            = var.pod_cidr
    service_cidr        = var.service_cidr
    dns_service_ip      = var.dns_service_ip
    load_balancer_sku   = "standard"
    outbound_type       = "loadBalancer"
  }

  auto_scaler_profile {
    balance_similar_node_groups = true
    expander                    = "least-waste"
    scale_down_unneeded         = "10m"
  }

  # System pool: CriticalAddonsOnly=true:NoSchedule
  default_node_pool {
    name                         = "system"
    vm_size                      = var.system_pool.vm_size
    auto_scaling_enabled         = true
    min_count                    = var.system_pool.min_count
    max_count                    = var.system_pool.max_count
    only_critical_addons_enabled = true
    vnet_subnet_id               = var.aks_subnet_id
    zones                        = var.zones
    os_sku                       = "AzureLinux"
    max_pods                     = 110
    temporary_name_for_rotation  = "systemtmp"
    node_labels = {
      "role" = "system"
    }
    upgrade_settings {
      max_surge = "33%"
    }
  }

  lifecycle {
    ignore_changes = [
      default_node_pool[0].node_count, # owned by the autoscaler
    ]
  }

  tags = var.tags
}

# Workload pool: 2–8 nodes, autoscaler on
resource "azurerm_kubernetes_cluster_node_pool" "workload" {
  name                  = "workload"
  kubernetes_cluster_id = azurerm_kubernetes_cluster.this.id
  mode                  = "User"
  vm_size               = var.workload_pool.vm_size
  auto_scaling_enabled  = true
  min_count             = var.workload_pool.min_count
  max_count             = var.workload_pool.max_count
  vnet_subnet_id        = var.aks_subnet_id
  zones                 = var.zones
  os_sku                = "AzureLinux"
  max_pods              = 110
  node_labels = {
    "role" = "workload"
  }
  upgrade_settings {
    max_surge = "33%"
  }
  lifecycle {
    # node_count is owned by the cluster autoscaler; max_count is tuned at runtime by the
    # Node Pool Agent (Terraform sets the initial 2–8 bounds only).
    ignore_changes = [node_count, max_count]
  }
  tags = var.tags
}

# Agent pool: 1–3 nodes, label role=agent, taint role=agent:NoSchedule
resource "azurerm_kubernetes_cluster_node_pool" "agent" {
  name                  = "agent"
  kubernetes_cluster_id = azurerm_kubernetes_cluster.this.id
  mode                  = "User"
  vm_size               = var.agent_pool.vm_size
  auto_scaling_enabled  = true
  min_count             = var.agent_pool.min_count
  max_count             = var.agent_pool.max_count
  vnet_subnet_id        = var.aks_subnet_id
  zones                 = var.zones
  os_sku                = "AzureLinux"
  max_pods              = 60
  node_labels = {
    "role" = "agent"
  }
  node_taints = ["role=agent:NoSchedule"]
  upgrade_settings {
    max_surge = "1"
  }
  lifecycle {
    ignore_changes = [node_count]
  }
  tags = var.tags
}

# Control-plane identity manages the LB / public IPs and joins the BYO subnet.
resource "azurerm_role_assignment" "cluster_network_contributor" {
  scope                            = var.network_contributor_scope
  role_definition_name             = "Network Contributor"
  principal_id                     = azurerm_kubernetes_cluster.this.identity[0].principal_id
  principal_type                   = "ServicePrincipal"
  skip_service_principal_aad_check = true
}

# Kubernetes cluster-admin (Azure RBAC) for the listed principals, e.g. the deploying user.
resource "azurerm_role_assignment" "cluster_admins" {
  for_each = toset(var.cluster_admin_principal_ids)

  scope                = azurerm_kubernetes_cluster.this.id
  role_definition_name = "Azure Kubernetes Service RBAC Cluster Admin"
  principal_id         = each.value
}
