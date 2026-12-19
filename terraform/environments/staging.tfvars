# staging environment - TEMPLATE. The values that identify a real deployment (subscription, object IDs,
# IP addresses, domain) never go in Git:
#   * azd up            fills these from the azd environment (terraform/main.tfvars.json); this file is unused
#   * CI (terraform.yml) reads the real file from the TF_VARS repository secret
#   * by hand           copy to environments/staging.local.tfvars (git-ignored), fill in, then
#                         terraform init -backend-config=<backend.hcl>
#                         terraform plan -var-file=environments/staging.local.tfvars
# The Container Apps image tags come from ../agent-images.auto.tfvars.json (loaded automatically).
subscription_id = "00000000-0000-0000-0000-000000000000"
project         = "smartaks"
environment     = "staging"
location        = "swedencentral"
zones           = ["1", "2", "3"]

# Operators who run Terraform: AKS RBAC Cluster Admin + Key Vault Secrets Officer (+ approvers group member
# when Terraform creates the group)
admin_principal_ids = [
  "00000000-0000-0000-0000-000000000000", # your Entra object ID: az ad signed-in-user show --query id -o tsv
]

# GitHub Actions OIDC identity (bootstrap/github-oidc.ps1); empty without CI
ci_principal_ids = []

network = {
  vnet_cidr                     = "10.41.0.0/16"
  aks_subnet_cidr               = "10.41.0.0/22"
  appgw_subnet_cidr             = "10.41.4.0/24"
  private_endpoints_subnet_cidr = "10.41.5.0/24"
  aca_subnet_cidr               = "10.41.6.0/24" # Container Apps environment (out-of-cluster agents)
}

kubernetes_version = null # the region's default AKS version at creation; or pin e.g. "1.37"
aks_sku_tier       = "Standard"

system_pool   = { vm_size = "Standard_D4s_v5", min_count = 2, max_count = 3 }
workload_pool = { vm_size = "Standard_D4s_v5", min_count = 2, max_count = 8 }
agent_pool    = { vm_size = "Standard_D2s_v5", min_count = 1, max_count = 3 }

# App Insights the web apps report to (created by bootstrap/bootstrap-state.ps1 -Prefix <project>)
app_insights = {
  name                = "appi-smartaks-web"
  resource_group_name = "rg-smartaks-shared"
}

log_retention_days = 30
log_daily_quota_gb = 10

# Public hostnames: store., ops., grafana., admin.<zone>. Terraform creates the Azure DNS zone; it creates the
# NS delegation too when the parent zone is an Azure DNS zone (else delegate it at your DNS provider).
dns_zone_name   = "staging.aks.example.com"
dns_parent_zone = null # { name = "example.com", resource_group_name = "rg-dns" }

# Flux v2 source. https:// for a public repository; ssh:// + bootstrap/flux-deploy-key.ps1 for a private one.
gitops = {
  repo_url = "https://github.com/<owner>/intelligent-aks.git"
  branch   = "main"
}

# Store admin UI (admin.<zone>) is only reachable from these source IPs
admin_allowed_cidrs = [
  "203.0.113.10/32", # documentation address: put your public IP here
]

# Ops portal approvers: an existing Entra group, or "" to let Terraform create one with the operators in it
approvers_group_object_id = ""

# LLM advisor (Step 18): Claude on an existing Microsoft Foundry account via managed identity (no key).
# Empty foundry_account = LLM layer off (unmatched escalations go to a human).
llm = {
  foundry_account        = ""
  foundry_resource_group = ""
  deployment             = "claude-opus-5-5"
  max_calls_per_hour     = 10
  timeout_seconds        = 30
  daily_spend_alert_usd  = 10
  anomaly_interval_hours = 4
}
