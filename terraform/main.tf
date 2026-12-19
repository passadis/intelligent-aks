locals {
  env_short   = { dev = "dev", staging = "stg", prod = "prd" }[var.environment]
  name_prefix = "${var.project}-${local.env_short}"
  # Deterministic suffix for globally unique names (ACR, Key Vault)
  suffix = substr(sha1("${var.subscription_id}-${var.environment}"), 0, 6)

  tags = merge({
    project     = "intelligent-aks"
    environment = var.environment
    managed-by  = "terraform"
  }, var.tags)
}

resource "azurerm_resource_group" "main" {
  name     = "rg-${local.name_prefix}"
  location = var.location
  tags     = local.tags
}

module "networking" {
  source = "./modules/networking"

  name_prefix                   = local.name_prefix
  location                      = var.location
  resource_group_name           = azurerm_resource_group.main.name
  vnet_cidr                     = var.network.vnet_cidr
  aks_subnet_cidr               = var.network.aks_subnet_cidr
  appgw_subnet_cidr             = var.network.appgw_subnet_cidr
  private_endpoints_subnet_cidr = var.network.private_endpoints_subnet_cidr
  aca_subnet_cidr               = var.network.aca_subnet_cidr
  tags                          = local.tags
}

module "monitoring" {
  source = "./modules/monitoring"

  name_prefix                 = local.name_prefix
  location                    = var.location
  resource_group_name         = azurerm_resource_group.main.name
  app_insights_name           = var.app_insights.name
  app_insights_resource_group = var.app_insights.resource_group_name
  aks_cluster_id              = module.aks.id
  aks_cluster_name            = module.aks.name
  aks_oidc_issuer_url         = module.aks.oidc_issuer_url
  log_retention_days          = var.log_retention_days
  log_daily_quota_gb          = var.log_daily_quota_gb
  alert_emails                = var.alert_emails
  alert_webhooks              = var.alert_webhooks
  tags                        = local.tags
}

module "aks" {
  source = "./modules/aks"

  name_prefix                 = local.name_prefix
  location                    = var.location
  resource_group_name         = azurerm_resource_group.main.name
  kubernetes_version          = var.kubernetes_version
  sku_tier                    = var.aks_sku_tier
  zones                       = var.zones
  aks_subnet_id               = module.networking.aks_subnet_id
  pod_cidr                    = var.network.pod_cidr
  service_cidr                = var.network.service_cidr
  dns_service_ip              = var.network.dns_service_ip
  log_analytics_workspace_id  = module.monitoring.log_analytics_workspace_id
  system_pool                 = var.system_pool
  workload_pool               = var.workload_pool
  agent_pool                  = var.agent_pool
  network_contributor_scope   = azurerm_resource_group.main.id
  cluster_admin_principal_ids = var.admin_principal_ids
  tags                        = local.tags

  # Flux v2
  gitops = var.gitops == null ? null : {
    repo_url        = var.gitops.repo_url
    branch          = var.gitops.branch
    path            = var.gitops.path
    ssh_known_hosts = local.gitops_ssh ? var.github_ssh_known_hosts : null
  }
  gitops_ssh_private_key = local.gitops_ssh ? data.azurerm_key_vault_secret.flux_deploy_key[0].value : null
  gitops_substitutions   = local.cluster_vars
}

# CI (GitHub OIDC identity, terraform/bootstrap) starts the integration tests (Step 19,
# .github/workflows/integration-tests.yml) through `az aks command invoke`. Its Kubernetes rights are
# limited to namespace e2e, where the runner Jobs live: the Jobs themselves (ServiceAccount
# e2e/e2e-runner, agents/integration-tests/manifests) do the work in web-apps. Pod logs = pods/read.
resource "azurerm_role_definition" "e2e_runner" {
  name        = "${local.name_prefix} integration-test runner (AKS namespace e2e)"
  scope       = module.aks.id
  description = "Start, read and delete integration-test Jobs; read their ConfigMap and pods (incl. logs)."
  permissions {
    actions = []
    data_actions = [
      "Microsoft.ContainerService/managedClusters/batch/jobs/read",
      "Microsoft.ContainerService/managedClusters/batch/jobs/write",
      "Microsoft.ContainerService/managedClusters/batch/jobs/delete",
      "Microsoft.ContainerService/managedClusters/configmaps/read",
      "Microsoft.ContainerService/managedClusters/pods/read",
    ]
  }
  assignable_scopes = [module.aks.id]
}

resource "azurerm_role_assignment" "ci_e2e_runner" {
  for_each           = toset(var.ci_principal_ids)
  scope              = "${module.aks.id}/namespaces/e2e"
  role_definition_id = azurerm_role_definition.e2e_runner.role_definition_resource_id
  principal_id       = each.value
}

# Flux reads a public repository over HTTPS without credentials. A private repository needs an ssh:// URL
# and a read-only deploy key in Key Vault, uploaded by bootstrap/flux-deploy-key.ps1 (never in Git).
locals {
  gitops_ssh = var.gitops == null ? false : startswith(var.gitops.repo_url, "ssh://")
}

data "azurerm_key_vault_secret" "flux_deploy_key" {
  count = local.gitops_ssh ? 1 : 0

  name         = var.gitops.ssh_key_secret_name
  key_vault_id = module.keyvault.id
}

# Non-secret environment values injected into k8s-base manifests as ${VAR}
# by the root Flux Kustomization (postBuild.substitute).
locals {
  cluster_vars = {
    ENVIRONMENT             = var.environment
    AZURE_TENANT_ID         = module.keyvault.tenant_id
    AZURE_SUBSCRIPTION_ID   = var.subscription_id
    CLUSTER_NAME            = "aks-${local.name_prefix}"
    INGRESS_RESOURCE_GROUP  = azurerm_resource_group.main.name
    INGRESS_PIP_NAME        = module.dns.ingress_public_ip_name
    DNS_ZONE                = var.dns_zone_name
    DNS_ZONE_RESOURCE_GROUP = module.dns.resource_group_name
    CERT_MANAGER_CLIENT_ID  = module.dns.cert_manager_identity_client_id
    # Two substitution hops, each on re-serialized YAML: root renders the child Kustomization
    # (the quotes keep it a *string* there), the child renders admin.yaml (where it becomes a list).
    ADMIN_ALLOWED_CIDRS = "'${jsonencode(var.admin_allowed_cidrs)}'"
    KEYVAULT_NAME       = module.keyvault.name
    KUBELET_CLIENT_ID   = module.aks.kubelet_identity.client_id
    ACR_LOGIN_SERVER    = module.acr.login_server
    APPINSIGHTS_APP_ID  = module.monitoring.app_insights_app_id
    # Prometheus remote-write to the Azure Monitor workspace (workload identity)
    PROMETHEUS_REMOTE_WRITE_URL = module.monitoring.prometheus_remote_write_url
    PROMETHEUS_CLIENT_ID        = module.monitoring.prometheus_identity_client_id
    # Ops portal (approvals): Entra app used by oauth2-proxy via workload identity
    OPS_PORTAL_CLIENT_ID = azuread_application.ops_portal.client_id
    APPROVERS_GROUP_ID   = local.approvers_group_id
    POD_CIDR             = var.network.pod_cidr
    # Deployment Agent: reads App Insights (pre-deploy baselines) via workload identity
    DEPLOYMENT_AGENT_CLIENT_ID = azurerm_user_assigned_identity.deployment_agent.client_id
    # Node Pool Agent (Azure Container Apps): Kubernetes RBAC subject of its managed identity
    NODE_POOL_AGENT_PRINCIPAL_ID    = azurerm_user_assigned_identity.node_pool_agent.principal_id
    SECURITY_AGENT_PRINCIPAL_ID     = azurerm_user_assigned_identity.security_agent.principal_id
    ORCHESTRATOR_AGENT_PRINCIPAL_ID = azurerm_user_assigned_identity.orchestrator_agent.principal_id
    # Out-of-cluster agents scraped by Prometheus: <app>.<internal environment domain>
    ACA_DEFAULT_DOMAIN     = azurerm_container_app_environment.agents.default_domain
    NODE_POOL_AGENT_APP    = azurerm_container_app.node_pool_agent.name
    SECURITY_AGENT_APP     = azurerm_container_app.security_agent.name
    ORCHESTRATOR_AGENT_APP = azurerm_container_app.orchestrator_agent.name
    # Grafana Entra ID sign-in (workload identity, no client secret)
    GRAFANA_CLIENT_ID = azuread_application.grafana.client_id
    # Ops portal admin chat (Step 18): Claude on Microsoft Foundry (empty = chat off)
    FOUNDRY_BASE_URL   = local.foundry_base_url
    FOUNDRY_DEPLOYMENT = var.llm.deployment
  }
}

module "acr" {
  source = "./modules/acr"

  name                = replace("acr${local.name_prefix}${local.suffix}", "-", "")
  location            = var.location
  resource_group_name = azurerm_resource_group.main.name
  kubelet_object_id   = module.aks.kubelet_identity.object_id
  push_principal_ids  = distinct(concat(var.acr_push_principal_ids, var.ci_principal_ids))
  tags                = local.tags
}

module "keyvault" {
  source = "./modules/keyvault"

  name                           = "kv-${local.name_prefix}-${local.suffix}"
  location                       = var.location
  resource_group_name            = azurerm_resource_group.main.name
  kubelet_object_id              = module.aks.kubelet_identity.object_id
  secrets_officer_principal_ids  = distinct(concat(var.admin_principal_ids, var.ci_principal_ids))
  app_insights_connection_string = module.monitoring.app_insights_connection_string
  purge_protection_enabled       = var.environment == "prod"
  soft_delete_retention_days     = var.environment == "prod" ? 90 : 7
  tags                           = local.tags
}

# ---------------------------------------------------------------------------
# First-deployment prerequisites, created by idempotent scripts so that one `terraform apply`
# (or `azd up`) works on an empty subscription. Nothing they create enters the Terraform state.
#   * platform secrets: generated passwords and placeholders in Key Vault (values never in state);
#     the Container Apps and the CSI volumes reference them, so they must exist first;
#   * agent images: the Container Apps need their image tags in ACR. Tags that already exist (CI
#     pushes them before Terraform runs) are skipped, so this is a quick check after the first run.
# Both need PowerShell 7 and a signed-in Azure CLI on the machine that runs Terraform.
# ---------------------------------------------------------------------------
resource "terraform_data" "platform_secrets" {
  triggers_replace = [module.keyvault.id]

  provisioner "local-exec" {
    interpreter = ["pwsh", "-NoProfile", "-NonInteractive", "-File"]
    command     = "${path.module}/bootstrap/platform-secrets.ps1"
    environment = {
      PLATFORM_SECRETS_KEYVAULT = module.keyvault.name
    }
  }
}

resource "terraform_data" "agent_images" {
  triggers_replace = [module.acr.id, jsonencode(var.agent_images)]

  provisioner "local-exec" {
    interpreter = ["pwsh", "-NoProfile", "-NonInteractive", "-File"]
    command     = "${path.module}/bootstrap/build-images.ps1"
    environment = {
      BUILD_IMAGES_REGISTRY = module.acr.name
      BUILD_IMAGES_ONLY     = join(",", [for k, v in var.agent_images : "${k}:${v}"])
    }
  }
}

module "dns" {
  source = "./modules/dns"

  name_prefix         = local.name_prefix
  location            = var.location
  resource_group_name = azurerm_resource_group.main.name
  zone_name           = var.dns_zone_name
  aks_oidc_issuer_url = module.aks.oidc_issuer_url
  parent_zone         = var.dns_parent_zone
  zones               = var.zones
  tags                = local.tags
}

# ---------------------------------------------------------------------------
# Ops portal (ops.<zone>): Entra sign-in for approvals (Step 11)
#
# oauth2-proxy (sidecar of the portal) signs users in with this app registration.
# No client secret: oauth2-proxy authenticates as the app with the federated token of
# the agents/ops-portal ServiceAccount (AKS workload identity).
# Only members of the approvers group can sign in at all (app role assignment required)
# and oauth2-proxy re-checks the group claim (--allowed-group).
# ---------------------------------------------------------------------------
# An existing group (approvers_group_object_id), or one created here with the operators as members.
data "azuread_group" "approvers" {
  count     = var.approvers_group_object_id == "" ? 0 : 1
  object_id = var.approvers_group_object_id
}

resource "azuread_group" "approvers" {
  count            = var.approvers_group_object_id == "" ? 1 : 0
  display_name     = "${local.name_prefix}-approvers"
  description      = "Sign in to the ops portal (ops.${var.dns_zone_name}) and approve agent actions."
  security_enabled = true
  owners           = local.entra_owners
  members          = var.admin_principal_ids
}

locals {
  # stable whoever runs Terraform (an operator locally or the GitHub identity in CI)
  entra_owners       = distinct(concat(var.admin_principal_ids, var.ci_principal_ids))
  approvers_group_id = var.approvers_group_object_id == "" ? azuread_group.approvers[0].object_id : data.azuread_group.approvers[0].object_id
  ops_portal_host    = "ops.${var.dns_zone_name}"
  msgraph_app_id     = "00000003-0000-0000-c000-000000000000"
  msgraph_user_read  = "e1fe6dd8-ba31-4d61-89e7-88639da4683d" # delegated User.Read
}

resource "azuread_application" "ops_portal" {
  display_name            = "${local.name_prefix}-ops-portal"
  sign_in_audience        = "AzureADMyOrg"
  owners                  = local.entra_owners
  group_membership_claims = ["SecurityGroup"]

  web {
    redirect_uris = ["https://${local.ops_portal_host}/oauth2/callback"]
  }

  optional_claims {
    id_token {
      name = "email"
    }
  }

  required_resource_access {
    resource_app_id = local.msgraph_app_id
    resource_access {
      id   = local.msgraph_user_read
      type = "Scope"
    }
  }
}

resource "azuread_service_principal" "ops_portal" {
  client_id                    = azuread_application.ops_portal.client_id
  app_role_assignment_required = true # only assigned principals (the approvers group) can sign in
  owners                       = local.entra_owners
}

resource "azuread_app_role_assignment" "ops_portal_approvers" {
  app_role_id         = "00000000-0000-0000-0000-000000000000" # default access
  principal_object_id = local.approvers_group_id
  resource_object_id  = azuread_service_principal.ops_portal.object_id
}

resource "azuread_application_federated_identity_credential" "ops_portal" {
  application_id = azuread_application.ops_portal.id
  display_name   = "aks-agents-ops-portal"
  description    = "oauth2-proxy in agents/ops-portal (AKS workload identity)"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = module.aks.oidc_issuer_url
  subject        = "system:serviceaccount:agents:ops-portal"
}

# ---------------------------------------------------------------------------
# Deployment Agent (Step 12): reads request telemetry from App Insights for apps that send it
# (error rate / p99 baselines before and after a rollout). Workload identity: the agent's
# ServiceAccount exchanges its projected token for this identity; read-only on App Insights.
# ---------------------------------------------------------------------------
resource "azurerm_user_assigned_identity" "deployment_agent" {
  name                = "id-${local.name_prefix}-deployment-agent"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_federated_identity_credential" "deployment_agent" {
  name                      = "aks-agents-deployment-agent"
  user_assigned_identity_id = azurerm_user_assigned_identity.deployment_agent.id
  issuer                    = module.aks.oidc_issuer_url
  subject                   = "system:serviceaccount:agents:deployment-agent"
  audience                  = ["api://AzureADTokenExchange"]
}

resource "azurerm_role_assignment" "deployment_agent_appinsights" {
  scope                = module.monitoring.app_insights_id
  role_definition_name = "Monitoring Reader"
  principal_id         = azurerm_user_assigned_identity.deployment_agent.principal_id
  principal_type       = "ServicePrincipal"
}

# ---------------------------------------------------------------------------
# Node Pool Agent (Step 13): out of the cluster, on Azure Container Apps (FastAPI).
# Its user-assigned identity is used for
#   * ARM: read the cluster, change agent pool autoscaler ranges, start upgrades (custom roles,
#     nothing else on the cluster), read the supported Kubernetes versions (subscription);
#   * the AKS API server: Entra token, Kubernetes RBAC agent-infra (k8s-base/rbac, bound to the
#     principal ID through the NODE_POOL_AGENT_PRINCIPAL_ID Flux variable);
#   * the Azure Monitor workspace: PromQL over the metrics kube-prometheus-stack remote-writes;
#   * ACR pull, and the Slack webhook secret in Key Vault (mounted as a file, never an env var).
# ---------------------------------------------------------------------------
locals {
  node_pool_agent_kv_secrets = ["slack-webhook-url"] # add teams-webhook-url once that secret exists
  # Terraform's autoscaler max per pool (lifecycle ignore_changes on max_count lets the agent move it)
  pool_max_counts = {
    system   = var.system_pool.max_count
    workload = var.workload_pool.max_count
    agent    = var.agent_pool.max_count
  }
}

resource "azurerm_user_assigned_identity" "node_pool_agent" {
  name                = "id-${local.name_prefix}-node-pool-agent"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_role_definition" "node_pool_agent_cluster" {
  name        = "${local.name_prefix} node-pool-agent (AKS autoscaler and upgrades)"
  scope       = module.aks.id
  description = "Node Pool Agent: read the cluster, tune agent pool autoscaler ranges, start approved upgrades."
  permissions {
    actions = [
      "Microsoft.ContainerService/managedClusters/read",
      "Microsoft.ContainerService/managedClusters/write", # upgrades only, after human approval
      "Microsoft.ContainerService/managedClusters/agentPools/read",
      "Microsoft.ContainerService/managedClusters/agentPools/write",
      "Microsoft.ContainerService/managedClusters/upgradeProfiles/read",
      "Microsoft.ContainerService/managedClusters/listClusterUserCredential/action",
    ]
  }
  assignable_scopes = [module.aks.id]
}

resource "azurerm_role_definition" "node_pool_agent_versions" {
  name        = "${local.name_prefix} node-pool-agent (Kubernetes versions)"
  scope       = "/subscriptions/${var.subscription_id}"
  description = "Node Pool Agent: list the Kubernetes versions AKS supports in a region (N-2 check)."
  permissions {
    actions = ["Microsoft.ContainerService/locations/kubernetesversions/read"]
  }
  assignable_scopes = ["/subscriptions/${var.subscription_id}"]
}

resource "azurerm_role_assignment" "node_pool_agent_cluster" {
  scope              = module.aks.id
  role_definition_id = azurerm_role_definition.node_pool_agent_cluster.role_definition_resource_id
  principal_id       = azurerm_user_assigned_identity.node_pool_agent.principal_id
  principal_type     = "ServicePrincipal"
}

resource "azurerm_role_assignment" "node_pool_agent_versions" {
  scope              = "/subscriptions/${var.subscription_id}"
  role_definition_id = azurerm_role_definition.node_pool_agent_versions.role_definition_resource_id
  principal_id       = azurerm_user_assigned_identity.node_pool_agent.principal_id
  principal_type     = "ServicePrincipal"
}

resource "azurerm_role_assignment" "node_pool_agent_metrics" {
  scope                = module.monitoring.azure_monitor_workspace_id
  role_definition_name = "Monitoring Data Reader"
  principal_id         = azurerm_user_assigned_identity.node_pool_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "node_pool_agent_acr" {
  scope                = module.acr.id
  role_definition_name = "AcrPull"
  principal_id         = azurerm_user_assigned_identity.node_pool_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "node_pool_agent_secrets" {
  for_each             = toset(local.node_pool_agent_kv_secrets)
  scope                = "${module.keyvault.id}/secrets/${each.key}"
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.node_pool_agent.principal_id
  principal_type       = "ServicePrincipal"
}

# Container Apps environment for the out-of-cluster agents (Node Pool, Security, Orchestrator).
# Logs go to the cluster's Log Analytics workspace.
resource "azurerm_container_app_environment" "agents" {
  name                       = "cae-${local.name_prefix}-agents"
  location                   = azurerm_resource_group.main.location
  resource_group_name        = azurerm_resource_group.main.name
  logs_destination           = "log-analytics"
  log_analytics_workspace_id = module.monitoring.log_analytics_workspace_id
  tags                       = local.tags

  # Internal environment in the AKS VNet (Step 16): the apps get a private IP only, so the
  # in-cluster Prometheus scrapes their /metrics over the VNet; nothing is internet-facing.
  infrastructure_subnet_id           = module.networking.aca_subnet_id
  internal_load_balancer_enabled     = true
  public_network_access              = "Disabled"
  infrastructure_resource_group_name = "rg-${local.name_prefix}-aca-infra" # created and managed by Azure

  # Azure adds this default profile to every new environment; declared so plans stay clean
  workload_profile {
    name                  = "Consumption"
    workload_profile_type = "Consumption"
  }
}

# The internal environment's default domain resolves (inside the VNet) to its private IP.
resource "azurerm_private_dns_zone" "agents_env" {
  name                = azurerm_container_app_environment.agents.default_domain
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "agents_env" {
  name                 = "aca-agents"
  private_dns_zone_id  = azurerm_private_dns_zone.agents_env.id
  virtual_network_id   = module.networking.vnet_id
  registration_enabled = false
  tags                 = local.tags
}

resource "azurerm_private_dns_a_record" "agents_env_wildcard" {
  name                = "*"
  private_dns_zone_id = azurerm_private_dns_zone.agents_env.id
  ttl                 = 300
  records             = [azurerm_container_app_environment.agents.static_ip_address]
}

resource "azurerm_container_app" "node_pool_agent" {
  name                         = "ca-${local.name_prefix}-node-pool-agent"
  container_app_environment_id = azurerm_container_app_environment.agents.id
  resource_group_name          = azurerm_resource_group.main.name
  revision_mode                = "Single"
  workload_profile_name        = "Consumption"
  tags                         = local.tags

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.node_pool_agent.id]
  }

  registry {
    server   = module.acr.login_server
    identity = azurerm_user_assigned_identity.node_pool_agent.id
  }

  dynamic "secret" {
    for_each = toset(local.node_pool_agent_kv_secrets)
    content {
      name                = secret.key
      identity            = azurerm_user_assigned_identity.node_pool_agent.id
      key_vault_secret_id = "${module.keyvault.vault_uri}secrets/${secret.key}"
    }
  }

  # internal only: /status and /metrics are reachable from inside the environment, not the internet
  ingress {
    external_enabled = true # internal environment: reachable from the VNet only (Prometheus)
    target_port      = 8080
    transport        = "http"
    traffic_weight {
      latest_revision = true
      percentage      = 100
    }
  }

  template {
    # exactly one replica: the agent loop is a singleton (no leader election)
    min_replicas = 1
    max_replicas = 1

    container {
      name   = "node-pool-agent"
      image  = "${module.acr.login_server}/node-pool-agent:${var.agent_images["node-pool-agent"]}"
      cpu    = 0.25
      memory = "0.5Gi"

      dynamic "env" {
        for_each = {
          AZURE_CLIENT_ID       = azurerm_user_assigned_identity.node_pool_agent.client_id
          AZURE_SUBSCRIPTION_ID = var.subscription_id
          AKS_RESOURCE_GROUP    = azurerm_resource_group.main.name
          AKS_CLUSTER_NAME      = module.aks.name
          PROMETHEUS_URL        = module.monitoring.azure_monitor_workspace_query_endpoint
          MANAGED_POOLS         = join(",", var.node_pool_agent.managed_pools)
          # the Terraform max of each managed pool: the floor of the low-utilisation rule
          POOL_BASELINE_MAX = join(",", [
            for p in var.node_pool_agent.managed_pools : "${p}=${local.pool_max_counts[p]}" if contains(keys(local.pool_max_counts), p)
          ])
          AGENT_DRY_RUN         = tostring(var.node_pool_agent.dry_run)
          AGENT_EVENT_TTL_HOURS = "72"
          NOTIFY_ENABLED        = "true"
          NOTIFY_SECRETS_DIR    = "/mnt/secrets"
          NOTIFY_MIN_SEVERITY   = "high"
          OPS_PORTAL_URL        = "https://ops.${var.dns_zone_name}"
          LOG_LEVEL             = "INFO"
        }
        content {
          name  = env.key
          value = env.value
        }
      }

      volume_mounts {
        name = "secrets"
        path = "/mnt/secrets"
      }

      liveness_probe {
        transport               = "HTTP"
        port                    = 8080
        path                    = "/healthz"
        initial_delay           = 30
        interval_seconds        = 60
        failure_count_threshold = 3
      }
    }

    volume {
      name         = "secrets"
      storage_type = "Secret"
    }
  }

  depends_on = [
    azurerm_role_assignment.node_pool_agent_acr,
    azurerm_role_assignment.node_pool_agent_secrets,
    terraform_data.agent_images,
    terraform_data.platform_secrets,
  ]
}

# ---------------------------------------------------------------------------
# Security Agent (Step 14): out of the cluster, same Container Apps environment, scans every 6 hours.
# Its user-assigned identity is used for
#   * ARM: the cluster's user credentials (API server URL / CA) only (custom role);
#   * Azure Resource Graph: Defender for Containers vulnerability findings (Security Reader);
#   * the AKS API server: Entra token, Kubernetes RBAC agent-infra (read; cert-manager renewals),
#     bound to the principal ID through the SECURITY_AGENT_PRINCIPAL_ID Flux variable;
#   * ACR: AcrPull, so Trivy can scan the agent images Defender has no results for;
#   * Key Vault: secret *metadata* (Key Vault Reader: never values) for the rotation check, and the
#     Slack webhook secret (mounted as a file, never an env var).
# ---------------------------------------------------------------------------
locals {
  security_agent_kv_secrets = ["slack-webhook-url"]
}

resource "azurerm_user_assigned_identity" "security_agent" {
  name                = "id-${local.name_prefix}-security-agent"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_role_definition" "security_agent_cluster" {
  name        = "${local.name_prefix} security-agent (AKS credentials)"
  scope       = module.aks.id
  description = "Security Agent: read the cluster and get its user kubeconfig (Entra ID auth, no secrets in it)."
  permissions {
    actions = [
      "Microsoft.ContainerService/managedClusters/read",
      "Microsoft.ContainerService/managedClusters/listClusterUserCredential/action",
    ]
  }
  assignable_scopes = [module.aks.id]
}

resource "azurerm_role_assignment" "security_agent_cluster" {
  scope              = module.aks.id
  role_definition_id = azurerm_role_definition.security_agent_cluster.role_definition_resource_id
  principal_id       = azurerm_user_assigned_identity.security_agent.principal_id
  principal_type     = "ServicePrincipal"
}

resource "azurerm_role_assignment" "security_agent_defender" {
  scope                = "/subscriptions/${var.subscription_id}"
  role_definition_name = "Security Reader"
  principal_id         = azurerm_user_assigned_identity.security_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "security_agent_acr" {
  scope                = module.acr.id
  role_definition_name = "AcrPull"
  principal_id         = azurerm_user_assigned_identity.security_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "security_agent_kv_metadata" {
  scope                = module.keyvault.id
  role_definition_name = "Key Vault Reader"
  principal_id         = azurerm_user_assigned_identity.security_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "security_agent_secrets" {
  for_each             = toset(local.security_agent_kv_secrets)
  scope                = "${module.keyvault.id}/secrets/${each.key}"
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.security_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_container_app" "security_agent" {
  name                         = "ca-${local.name_prefix}-security-agent"
  container_app_environment_id = azurerm_container_app_environment.agents.id
  resource_group_name          = azurerm_resource_group.main.name
  revision_mode                = "Single"
  workload_profile_name        = "Consumption"
  tags                         = local.tags

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.security_agent.id]
  }

  registry {
    server   = module.acr.login_server
    identity = azurerm_user_assigned_identity.security_agent.id
  }

  dynamic "secret" {
    for_each = toset(local.security_agent_kv_secrets)
    content {
      name                = secret.key
      identity            = azurerm_user_assigned_identity.security_agent.id
      key_vault_secret_id = "${module.keyvault.vault_uri}secrets/${secret.key}"
    }
  }

  ingress {
    external_enabled = true # internal environment: reachable from the VNet only (Prometheus)
    target_port      = 8080
    transport        = "http"
    traffic_weight {
      latest_revision = true
      percentage      = 100
    }
  }

  template {
    min_replicas = 1
    max_replicas = 1

    container {
      name   = "security-agent"
      image  = "${module.acr.login_server}/security-agent:${var.agent_images["security-agent"]}"
      cpu    = 1.0 # Trivy: image layers are unpacked and analysed in this container
      memory = "2Gi"

      dynamic "env" {
        for_each = {
          AZURE_CLIENT_ID       = azurerm_user_assigned_identity.security_agent.client_id
          AZURE_SUBSCRIPTION_ID = var.subscription_id
          AKS_RESOURCE_GROUP    = azurerm_resource_group.main.name
          AKS_CLUSTER_NAME      = module.aks.name
          KEY_VAULT_URI         = module.keyvault.vault_uri
          LOOP_INTERVAL_SECONDS = tostring(var.security_agent.interval_hours * 3600)
          RBAC_IGNORE           = join(",", var.security_agent.rbac_ignore)
          WORKLOAD_ALLOW        = join(",", var.security_agent.workload_allow)
          AGENT_DRY_RUN         = tostring(var.security_agent.dry_run)
          AGENT_EVENT_TTL_HOURS = "168" # = finding cooldown: an open finding is not raised again meanwhile
          NOTIFY_ENABLED        = "true"
          NOTIFY_SECRETS_DIR    = "/mnt/secrets"
          NOTIFY_MIN_SEVERITY   = "high"
          OPS_PORTAL_URL        = "https://ops.${var.dns_zone_name}"
          LOG_LEVEL             = "INFO"
        }
        content {
          name  = env.key
          value = env.value
        }
      }

      volume_mounts {
        name = "secrets"
        path = "/mnt/secrets"
      }

      volume_mounts {
        name = "trivy-cache"
        path = "/tmp/trivy"
      }

      liveness_probe {
        transport               = "HTTP"
        port                    = 8080
        path                    = "/healthz"
        initial_delay           = 30
        interval_seconds        = 60
        failure_count_threshold = 3
      }
    }

    volume {
      name         = "secrets"
      storage_type = "Secret"
    }

    volume {
      name         = "trivy-cache"
      storage_type = "EmptyDir"
    }
  }

  depends_on = [
    azurerm_role_assignment.security_agent_acr,
    azurerm_role_assignment.security_agent_secrets,
    terraform_data.agent_images,
    terraform_data.platform_secrets,
  ]
}

# ---------------------------------------------------------------------------
# Orchestrator Agent (Step 15): out of the cluster, same Container Apps environment, always running.
# It correlates every agent's AgentEvents and keeps the incident log in Azure Table Storage.
# Its user-assigned identity is used for
#   * ARM: the cluster's user credentials (API server URL / CA) only (custom role);
#   * the AKS API server: Entra token, Kubernetes RBAC agent-infra (AgentEvents, cordon), bound to the
#     principal ID through the ORCHESTRATOR_AGENT_PRINCIPAL_ID Flux variable;
#   * the Azure Monitor workspace: PromQL (ingress traffic around a rollback);
#   * Table Storage: Storage Table Data Contributor (Entra only: the account has shared keys disabled);
#     the agent creates its table on start-up;
#   * Key Vault: the Slack webhook secret (mounted as a file, never an env var);
#   * Microsoft Foundry: Cognitive Services User on the existing account (Claude, Step 18) and Storage
#     Blob Data Contributor on the llm-audit container (the LLM audit trail). Kubernetes RBAC
#     agent-writer (RoleBinding in web-apps) lets it run the LLM plans that passed the guardrails or a human.
# ---------------------------------------------------------------------------
locals {
  orchestrator_agent_kv_secrets = ["slack-webhook-url"]
}

resource "azurerm_user_assigned_identity" "orchestrator_agent" {
  name                = "id-${local.name_prefix}-orchestrator-agent"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_storage_account" "agents_state" {
  name                            = replace("st${local.name_prefix}${local.suffix}", "-", "")
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  shared_access_key_enabled       = false # Entra ID only
  default_to_oauth_authentication = true
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_role_definition" "orchestrator_agent_cluster" {
  name        = "${local.name_prefix} orchestrator-agent (AKS credentials)"
  scope       = module.aks.id
  description = "Orchestrator Agent: read the cluster and get its user kubeconfig (Entra ID auth, no secrets in it)."
  permissions {
    actions = [
      "Microsoft.ContainerService/managedClusters/read",
      "Microsoft.ContainerService/managedClusters/listClusterUserCredential/action",
    ]
  }
  assignable_scopes = [module.aks.id]
}

resource "azurerm_role_assignment" "orchestrator_agent_cluster" {
  scope              = module.aks.id
  role_definition_id = azurerm_role_definition.orchestrator_agent_cluster.role_definition_resource_id
  principal_id       = azurerm_user_assigned_identity.orchestrator_agent.principal_id
  principal_type     = "ServicePrincipal"
}

resource "azurerm_role_assignment" "orchestrator_agent_tables" {
  scope                = azurerm_storage_account.agents_state.id
  role_definition_name = "Storage Table Data Contributor"
  principal_id         = azurerm_user_assigned_identity.orchestrator_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "orchestrator_agent_metrics" {
  scope                = module.monitoring.azure_monitor_workspace_id
  role_definition_name = "Monitoring Data Reader"
  principal_id         = azurerm_user_assigned_identity.orchestrator_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "orchestrator_agent_acr" {
  scope                = module.acr.id
  role_definition_name = "AcrPull"
  principal_id         = azurerm_user_assigned_identity.orchestrator_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "orchestrator_agent_secrets" {
  for_each             = toset(local.orchestrator_agent_kv_secrets)
  scope                = "${module.keyvault.id}/secrets/${each.key}"
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.orchestrator_agent.principal_id
  principal_type       = "ServicePrincipal"
}

# LLM advisor (Step 18): Claude on Microsoft Foundry with the orchestrator's identity (no API key) and
# the audit trail of every call (JSON blobs in llm-audit + the llmcalls index table).
data "azurerm_cognitive_account" "foundry" {
  count               = var.llm.foundry_account != "" ? 1 : 0
  name                = var.llm.foundry_account
  resource_group_name = var.llm.foundry_resource_group
}

locals {
  foundry_base_url = (
    var.llm.foundry_account != ""
    ? "https://${data.azurerm_cognitive_account.foundry[0].custom_subdomain_name}.services.ai.azure.com/anthropic"
    : ""
  )
}

resource "azurerm_role_assignment" "orchestrator_agent_foundry" {
  count                = var.llm.foundry_account != "" ? 1 : 0
  scope                = data.azurerm_cognitive_account.foundry[0].id
  role_definition_name = "Cognitive Services User"
  principal_id         = azurerm_user_assigned_identity.orchestrator_agent.principal_id
  principal_type       = "ServicePrincipal"
}

# the ops portal's admin chat calls Claude as the ops portal Entra app (its pod's workload identity)
resource "azurerm_role_assignment" "ops_portal_foundry" {
  count                = var.llm.foundry_account != "" ? 1 : 0
  scope                = data.azurerm_cognitive_account.foundry[0].id
  role_definition_name = "Cognitive Services User"
  principal_id         = azuread_service_principal.ops_portal.object_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_storage_container" "llm_audit" {
  name                  = "llm-audit"
  storage_account_id    = azurerm_storage_account.agents_state.id
  container_access_type = "private"
}

resource "azurerm_role_assignment" "orchestrator_agent_llm_audit" {
  scope                = azurerm_storage_container.llm_audit.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.orchestrator_agent.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_container_app" "orchestrator_agent" {
  name                         = "ca-${local.name_prefix}-orchestrator" # max 32 characters
  container_app_environment_id = azurerm_container_app_environment.agents.id
  resource_group_name          = azurerm_resource_group.main.name
  revision_mode                = "Single"
  workload_profile_name        = "Consumption"
  tags                         = local.tags

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.orchestrator_agent.id]
  }

  registry {
    server   = module.acr.login_server
    identity = azurerm_user_assigned_identity.orchestrator_agent.id
  }

  dynamic "secret" {
    for_each = toset(local.orchestrator_agent_kv_secrets)
    content {
      name                = secret.key
      identity            = azurerm_user_assigned_identity.orchestrator_agent.id
      key_vault_secret_id = "${module.keyvault.vault_uri}secrets/${secret.key}"
    }
  }

  ingress {
    external_enabled = true # internal environment: reachable from the VNet only (Prometheus)
    target_port      = 8080
    transport        = "http"
    traffic_weight {
      latest_revision = true
      percentage      = 100
    }
  }

  template {
    min_replicas = 1
    max_replicas = 1 # one correlator: the incident book lives in this process

    container {
      name   = "orchestrator-agent"
      image  = "${module.acr.login_server}/orchestrator-agent:${var.agent_images["orchestrator-agent"]}"
      cpu    = 0.5
      memory = "1Gi"

      dynamic "env" {
        for_each = {
          AZURE_CLIENT_ID            = azurerm_user_assigned_identity.orchestrator_agent.client_id
          AZURE_SUBSCRIPTION_ID      = var.subscription_id
          AKS_RESOURCE_GROUP         = azurerm_resource_group.main.name
          AKS_CLUSTER_NAME           = module.aks.name
          PROMETHEUS_URL             = module.monitoring.azure_monitor_workspace_query_endpoint
          TABLE_ENDPOINT             = azurerm_storage_account.agents_state.primary_table_endpoint
          TABLE_NAME                 = "incidents"
          CORRELATION_WINDOW_SECONDS = tostring(var.orchestrator_agent.correlation_window_minutes * 60)
          NODE_HOTSPOT_AGENTS        = tostring(var.orchestrator_agent.node_hotspot_agents)
          SUPPRESS_SECONDS           = tostring(var.orchestrator_agent.suppress_minutes * 60)
          AGENT_DRY_RUN              = tostring(var.orchestrator_agent.dry_run)
          AGENT_EVENT_KINDS          = "escalation,action,decision" # its DecisionEvents ask other agents to act
          FOUNDRY_BASE_URL           = local.foundry_base_url
          FOUNDRY_DEPLOYMENT         = var.llm.deployment
          LLM_MAX_CALLS_PER_HOUR     = tostring(var.llm.max_calls_per_hour)
          LLM_TIMEOUT_SECONDS        = tostring(var.llm.timeout_seconds)
          LLM_EFFORT                 = var.llm.effort
          LLM_MIN_CONFIDENCE         = tostring(var.llm.min_confidence)
          LLM_DAILY_SPEND_ALERT_USD  = tostring(var.llm.daily_spend_alert_usd)
          ANOMALY_INTERVAL_HOURS     = tostring(var.llm.anomaly_interval_hours)
          LLM_AUDIT_CONTAINER        = azurerm_storage_container.llm_audit.name
          LLM_AUDIT_TABLE            = "llmcalls"
          NOTIFY_ENABLED             = "true"
          NOTIFY_SECRETS_DIR         = "/mnt/secrets"
          NOTIFY_MIN_SEVERITY        = "high"
          OPS_PORTAL_URL             = "https://ops.${var.dns_zone_name}"
          LOG_LEVEL                  = "INFO"
        }
        content {
          name  = env.key
          value = env.value
        }
      }

      volume_mounts {
        name = "secrets"
        path = "/mnt/secrets"
      }

      liveness_probe {
        transport               = "HTTP"
        port                    = 8080
        path                    = "/healthz"
        initial_delay           = 30
        interval_seconds        = 60
        failure_count_threshold = 3
      }
    }

    volume {
      name         = "secrets"
      storage_type = "Secret"
    }
  }

  depends_on = [
    azurerm_role_assignment.orchestrator_agent_acr,
    azurerm_role_assignment.orchestrator_agent_secrets,
    azurerm_role_assignment.orchestrator_agent_tables,
    azurerm_role_assignment.orchestrator_agent_foundry,
    azurerm_role_assignment.orchestrator_agent_llm_audit,
    terraform_data.agent_images,
    terraform_data.platform_secrets,
  ]
}

# ---------------------------------------------------------------------------
# Grafana Entra ID sign-in (Step 16): app registration used by Grafana's [auth.azuread] with
# AKS workload identity (federated credential on the Grafana service account: no client secret).
# Any user of the tenant can sign in as Viewer; members of the approvers group get Admin
# (groups claim -> Grafana org_mapping). The local admin from Key Vault stays as break-glass.
# ---------------------------------------------------------------------------
locals {
  grafana_host = "grafana.${var.dns_zone_name}"
}

resource "azuread_application" "grafana" {
  display_name            = "${local.name_prefix}-grafana"
  sign_in_audience        = "AzureADMyOrg"
  owners                  = local.entra_owners
  group_membership_claims = ["SecurityGroup"]

  web {
    homepage_url  = "https://${local.grafana_host}"
    redirect_uris = ["https://${local.grafana_host}/login/azuread", "https://${local.grafana_host}/"]
  }

  optional_claims {
    id_token {
      name = "email"
    }
  }

  required_resource_access {
    resource_app_id = local.msgraph_app_id
    resource_access {
      id   = local.msgraph_user_read
      type = "Scope"
    }
  }
}

resource "azuread_service_principal" "grafana" {
  client_id                    = azuread_application.grafana.client_id
  app_role_assignment_required = false # every tenant user may sign in (Viewer)
  owners                       = local.entra_owners
}

resource "azuread_application_federated_identity_credential" "grafana" {
  application_id = azuread_application.grafana.id
  display_name   = "aks-monitoring-grafana"
  description    = "Grafana in kube-prometheus-stack (AKS workload identity)"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = module.aks.oidc_issuer_url
  subject        = "system:serviceaccount:monitoring:kube-prometheus-stack-grafana"
}
