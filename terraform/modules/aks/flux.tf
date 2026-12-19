# ---------------------------------------------------------------------------
# Flux v2 via the AKS-managed GitOps extension (microsoft.flux).
#
# Terraform only creates the extension and ONE root Kustomization pointing at
# k8s-base/flux-system/. Everything else (namespaces, RBAC, ingress, cert-manager,
# monitoring, web apps, agents) is declared in Git as Flux Kustomizations there.
#
# Environment values from Terraform (public IP name, DNS zone, Key Vault, ...) are
# injected as postBuild substitutions on the root Kustomization and passed down
# explicitly to child Kustomizations.
# ---------------------------------------------------------------------------
resource "azurerm_kubernetes_cluster_extension" "flux" {
  count = var.gitops == null ? 0 : 1

  name           = "flux"
  cluster_id     = azurerm_kubernetes_cluster.this.id
  extension_type = "microsoft.flux"

  configuration_settings = {
    # Single-tenant platform cluster: let Kustomizations/HelmReleases use the
    # controllers' own identity instead of a per-namespace 'flux-applier' SA.
    "multiTenancy.enforce" = "false"
    # Needed by deploy-agents.yml (Step 17) to bump image tags from ACR.
    "image-automation-controller.enabled" = "true"
    "image-reflector-controller.enabled"  = "true"
  }

  depends_on = [
    azurerm_kubernetes_cluster_node_pool.workload,
  ]
}

resource "azurerm_kubernetes_flux_configuration" "cluster" {
  count = var.gitops == null ? 0 : 1

  name       = "cluster-config" # => GitRepository flux-system/cluster-config
  cluster_id = azurerm_kubernetes_cluster.this.id
  namespace  = "flux-system"
  scope      = "cluster"

  git_repository {
    url                      = var.gitops.repo_url
    reference_type           = "branch"
    reference_value          = var.gitops.branch
    ssh_private_key_base64   = var.gitops_ssh_private_key == null ? null : base64encode(var.gitops_ssh_private_key)
    ssh_known_hosts_base64   = var.gitops.ssh_known_hosts == null ? null : base64encode(var.gitops.ssh_known_hosts)
    sync_interval_in_seconds = 120
    timeout_in_seconds       = 600
  }

  kustomizations {
    name                       = "flux-system"
    path                       = var.gitops.path
    sync_interval_in_seconds   = 120
    retry_interval_in_seconds  = 60
    timeout_in_seconds         = 600
    garbage_collection_enabled = true

    post_build {
      substitute = var.gitops_substitutions
    }
  }

  depends_on = [azurerm_kubernetes_cluster_extension.flux]
}
