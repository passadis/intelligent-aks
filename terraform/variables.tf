variable "subscription_id" {
  description = "Target Azure subscription."
  type        = string
}

variable "project" {
  type    = string
  default = "smartaks"
}

variable "environment" {
  type = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod."
  }
}

variable "location" {
  type    = string
  default = "swedencentral"
}

variable "zones" {
  type    = list(string)
  default = ["1", "2", "3"]
}

variable "tags" {
  type    = map(string)
  default = {}
}

# ---------------------------------------------------------------------------
# Access
# ---------------------------------------------------------------------------
variable "admin_principal_ids" {
  description = "Entra object IDs (operators, CI service principal) granted AKS RBAC Cluster Admin and Key Vault Secrets Officer. Must include whoever runs Terraform."
  type        = list(string)
}

variable "acr_push_principal_ids" {
  description = "Principals allowed to push images to ACR (CI)."
  type        = list(string)
  default     = []
}

variable "ci_principal_ids" {
  description = <<-EOT
    Object IDs of the GitHub Actions identity (terraform/bootstrap/github-oidc.ps1). Granted AcrPush and
    Key Vault Secrets Officer, and listed as owner of the Entra apps Terraform manages (it holds Graph
    Application.ReadWrite.OwnedBy, so it can only manage apps it owns). Not a cluster admin.
  EOT
  type        = list(string)
  default     = []
}

# ---------------------------------------------------------------------------
# Networking
# ---------------------------------------------------------------------------
variable "network" {
  type = object({
    vnet_cidr                     = string
    aks_subnet_cidr               = string
    appgw_subnet_cidr             = string
    private_endpoints_subnet_cidr = string
    aca_subnet_cidr               = string
    pod_cidr                      = optional(string, "192.168.0.0/16")
    service_cidr                  = optional(string, "172.16.0.0/16")
    dns_service_ip                = optional(string, "172.16.0.10")
  })
  default = {
    vnet_cidr                     = "10.40.0.0/16"
    aks_subnet_cidr               = "10.40.0.0/22"
    appgw_subnet_cidr             = "10.40.4.0/24"
    private_endpoints_subnet_cidr = "10.40.5.0/24"
    aca_subnet_cidr               = "10.40.6.0/24"
  }
}

# ---------------------------------------------------------------------------
# AKS
# ---------------------------------------------------------------------------
variable "kubernetes_version" {
  description = "AKS minor version alias, e.g. 1.37. null = the region's default version at creation."
  type        = string
  default     = null
}

variable "aks_sku_tier" {
  type    = string
  default = "Free"
}

variable "system_pool" {
  type = object({
    vm_size   = string
    min_count = number
    max_count = number
  })
  default = {
    vm_size   = "Standard_D4s_v5"
    min_count = 2
    max_count = 3
  }
}

variable "workload_pool" {
  type = object({
    vm_size   = string
    min_count = number
    max_count = number
  })
  default = {
    vm_size   = "Standard_D4s_v5"
    min_count = 2
    max_count = 8
  }
}

variable "agent_pool" {
  type = object({
    vm_size   = string
    min_count = number
    max_count = number
  })
  default = {
    vm_size   = "Standard_D2s_v5"
    min_count = 1
    max_count = 3
  }
}

# ---------------------------------------------------------------------------
# Monitoring
# ---------------------------------------------------------------------------
variable "app_insights" {
  description = "The EXISTING Application Insights component the web apps report to."
  type = object({
    name                = string
    resource_group_name = string
  })
}

variable "log_retention_days" {
  type    = number
  default = 30
}

variable "log_daily_quota_gb" {
  type    = number
  default = -1
}

variable "alert_emails" {
  description = "Receiver name => email. Prefer TF_VAR_alert_emails over committing addresses."
  type        = map(string)
  default     = {}
}

variable "alert_webhooks" {
  description = "Receiver name => { uri, severities }. Secret: pass via TF_VAR_alert_webhooks only."
  type = map(object({
    uri        = string
    severities = list(string)
  }))
  default = {}
}

# ---------------------------------------------------------------------------
# DNS
# ---------------------------------------------------------------------------
variable "dns_zone_name" {
  type = string
}

variable "dns_parent_zone" {
  description = "Parent Azure DNS zone to create the NS delegation in (null = delegate manually)."
  type = object({
    name                = string
    resource_group_name = string
  })
  default = null
}

# ---------------------------------------------------------------------------
# GitOps (Flux v2)
# ---------------------------------------------------------------------------
variable "gitops" {
  description = <<-EOT
    Flux source repo. https:// = a public repository, read without credentials. ssh:// = a private one:
    the read-only deploy key is read from Key Vault secret 'ssh_key_secret_name' (bootstrap/flux-deploy-key.ps1).
  EOT
  type = object({
    repo_url            = string
    branch              = optional(string, "main")
    path                = optional(string, "./k8s-base/flux-system")
    ssh_key_secret_name = optional(string, "flux-git-ssh-key")
  })
  default = null
}

variable "github_ssh_known_hosts" {
  description = "github.com host keys (from `gh api meta`), pinned so Flux verifies the Git host."
  type        = string
  default     = <<-EOT
    github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl
    github.com ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBEmKSENjQEezOmxkZMy7opKgwFB9nkt5YRrYMjNuG5N87uRgg6CLrbo5wAdT/y6v0mKV0U2w0WZ2YB/++Tpockg=
    github.com ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABgQCj7ndNxQowgcQnjshcLrqPEiiphnt+VTTvDP6mHBL9j1aNUkY4Ue1gvwnGLVlOhGeYrnZaMgRK6+PKCUXaDbC7qtbW8gIkhL7aGCsOr/C56SJMy/BCZfxd1nWzAOxSDPgVsmerOBYfNqltV9/hWCqBywINIR+5dIg6JTJ72pcEpEjcYgXkE2YEFXV1JHnsKgbLWNlhScqb2UmyRkQyytRLtL+38TGxkxCflmO+5Z8CSSNY7GidjMIZ7Q4zMjA2n1nGrlTDkzwDCsw+wqFPGQA179cnfGWOWRVruj16z6XyvxvjJwbz0wQZ75XK5tKSb7FNyeIEs4TT4jk+S4dhPeAUC5y+bDYirYgM4GC7uEnztnZyaVWQ7B381AK4Qdrwt51ZqExKbQpTUNn+EjqoTwvqNj4kqx5QUCI0ThS/YkOxJCXmPUWZbhjpCg56i+2aB6CmK2JGhn57K5mj0MNdBXA4/WnwH6XoPWJzK5Nyu2zB3nAZp+S5hpQs+p1vN1/wsjk=
  EOT
}

# ---------------------------------------------------------------------------
# Web apps
# ---------------------------------------------------------------------------
variable "admin_allowed_cidrs" {
  description = "Source CIDRs allowed to reach admin.<zone> (store admin UI). Everyone else gets 403."
  type        = list(string)
  validation {
    condition     = length(var.admin_allowed_cidrs) > 0 && alltrue([for c in var.admin_allowed_cidrs : can(cidrhost(c, 0))])
    error_message = "admin_allowed_cidrs must be a non-empty list of valid CIDRs."
  }
}

# ---------------------------------------------------------------------------
# Ops portal / approvals (Step 11)
# ---------------------------------------------------------------------------
variable "approvers_group_object_id" {
  description = <<-EOT
    Existing Entra security group whose members may sign in to the ops portal and approve agent actions.
    Empty = Terraform creates "<project>-<env>-approvers" with admin_principal_ids as members.
  EOT
  type        = string
  default     = ""
  validation {
    condition     = var.approvers_group_object_id == "" || can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", var.approvers_group_object_id))
    error_message = "approvers_group_object_id must be an Entra object ID (GUID) or empty."
  }
}

# ---------------------------------------------------------------------------
# Out-of-cluster agents on Azure Container Apps (Steps 13-15)
# ---------------------------------------------------------------------------
variable "node_pool_agent" {
  description = <<-EOT
    Node Pool Agent (Azure Container Apps). The image tag comes from agent_images.
    managed_pools: pools whose autoscaler max the agent tunes; the workload pool's Terraform
    max_count is the baseline it never lowers the max below.
  EOT
  type = object({
    managed_pools = optional(list(string), ["workload"])
    dry_run       = optional(bool, false)
  })
  default = {}
}

variable "security_agent" {
  description = "Security Agent (Azure Container Apps): scan interval, exemptions (regex lists), dry run."
  type = object({
    interval_hours = optional(number, 6)
    rbac_ignore    = optional(list(string), []) # "Kind/name" or "Kind/namespace/name", e.g. ClusterRoleBinding/team-.*
    workload_allow = optional(list(string), []) # "namespace/Kind/name" exempt from privileged / root checks
    dry_run        = optional(bool, false)
  })
  default = {}
}

variable "orchestrator_agent" {
  description = "Orchestrator Agent (Azure Container Apps): correlation window, node-hotspot threshold, bad-deploy suppression, dry run."
  type = object({
    correlation_window_minutes = optional(number, 30)
    node_hotspot_agents        = optional(number, 3)
    suppress_minutes           = optional(number, 60)
    dry_run                    = optional(bool, false)
  })
  default = {}
}

variable "llm" {
  description = <<-EOT
    Phase 4 LLM advisor (Step 18): Claude on an existing Microsoft Foundry account, called with the
    orchestrator's managed identity ("Cognitive Services User", no API key). Empty foundry_account turns
    the LLM layer off (unmatched escalations go to a human). Limits per CLAUDE.md: calls per hour,
    timeout per call (fallback: human), daily spend alert.
  EOT
  type = object({
    foundry_account        = optional(string, "")
    foundry_resource_group = optional(string, "")
    deployment             = optional(string, "claude-opus-5-5")
    max_calls_per_hour     = optional(number, 10)
    timeout_seconds        = optional(number, 30)
    effort                 = optional(string, "medium")
    min_confidence         = optional(number, 0.7)
    daily_spend_alert_usd  = optional(number, 10)
    anomaly_interval_hours = optional(number, 4)
  })
  default = {}
}

variable "agent_images" {
  description = <<-EOT
    Image tags (in the environment's ACR) of the out-of-cluster agents on Container Apps. Set in
    agent-images.auto.tfvars.json (loaded automatically), which CI (deploy-agents.yml) rewrites after
    pushing a new image. Missing tags are built on the first apply (terraform_data.agent_images).
  EOT
  type        = map(string)
  validation {
    condition     = alltrue([for k in ["node-pool-agent", "security-agent", "orchestrator-agent"] : contains(keys(var.agent_images), k)])
    error_message = "agent_images needs tags for node-pool-agent, security-agent and orchestrator-agent."
  }
}
