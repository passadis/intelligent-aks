variable "name_prefix" {
  type = string
}

variable "location" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "kubernetes_version" {
  description = "Minor version alias (e.g. 1.37) so patch auto-upgrades don't cause drift. null = AKS default."
  type        = string
  default     = null
}

variable "sku_tier" {
  description = "Free for dev, Standard (uptime SLA) for staging/prod."
  type        = string
  default     = "Free"
}

variable "aks_subnet_id" {
  type = string
}

variable "zones" {
  type    = list(string)
  default = ["1", "2", "3"]
}

variable "pod_cidr" {
  description = "Overlay pod CIDR (not routable in the VNet)."
  type        = string
  default     = "192.168.0.0/16"
}

variable "service_cidr" {
  type    = string
  default = "172.16.0.0/16"
}

variable "dns_service_ip" {
  type    = string
  default = "172.16.0.10"
}

variable "log_analytics_workspace_id" {
  description = "Workspace for Container Insights and Defender for Containers."
  type        = string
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
  validation {
    condition     = var.system_pool.min_count >= 2
    error_message = "System node pool needs at least 2 nodes."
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

variable "network_contributor_scope" {
  description = "Scope (resource group ID) where the cluster identity manages subnets, LBs and the ingress public IP."
  type        = string
}

variable "admin_group_object_ids" {
  description = "Entra ID groups with cluster-admin via Entra integration."
  type        = list(string)
  default     = []
}

variable "cluster_admin_principal_ids" {
  description = "Principals granted 'Azure Kubernetes Service RBAC Cluster Admin' on the cluster."
  type        = list(string)
  default     = []
}

variable "tags" {
  type    = map(string)
  default = {}
}

# ---------------------------------------------------------------------------
# GitOps (Flux v2)
# ---------------------------------------------------------------------------
variable "gitops" {
  description = "Flux GitOps source. null disables Flux."
  type = object({
    repo_url        = string # https://github.com/<owner>/<repo>.git (public) or ssh://git@github.com/... (deploy key)
    branch          = string
    path            = string           # root Kustomization path, e.g. ./k8s-base/flux-system
    ssh_known_hosts = optional(string) # ssh:// only
  })
  default = null
}

variable "gitops_ssh_private_key" {
  description = "Read-only deploy key (PEM) for ssh:// URLs. Comes from Key Vault, never from Git. null for https://."
  type        = string
  default     = null
  sensitive   = true
}

variable "gitops_substitutions" {
  description = "Variables substituted into k8s-base manifests by the root Flux Kustomization."
  type        = map(string)
  default     = {}
}
