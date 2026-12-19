variable "name_prefix" {
  type = string
}

variable "location" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "app_insights_name" {
  description = "Name of the EXISTING Application Insights component used by the web apps."
  type        = string
}

variable "app_insights_resource_group" {
  type = string
}

variable "aks_cluster_id" {
  type = string
}

variable "aks_cluster_name" {
  type = string
}

variable "log_retention_days" {
  type    = number
  default = 30
}

variable "log_daily_quota_gb" {
  description = "Daily ingestion cap for the cluster workspace (-1 = unlimited)."
  type        = number
  default     = -1
}

variable "aks_diagnostic_log_categories" {
  description = <<-EOT
    AKS control-plane log categories. 'kube-audit-admin' is the audit log without
    get/list events (much cheaper than 'kube-audit'); switch to 'kube-audit' if full
    read auditing is required.
  EOT
  type        = list(string)
  default     = ["kube-apiserver", "kube-audit-admin", "kube-controller-manager"]
}

variable "alert_emails" {
  description = "Map of receiver name => email address for both action groups."
  type        = map(string)
  default     = {}
}

variable "alert_webhooks" {
  description = "Map of receiver name => { uri, severities = [\"ops\", \"critical\"] }. Supply via TF_VAR_alert_webhooks."
  type = map(object({
    uri        = string
    severities = list(string)
  }))
  default = {}
}

variable "tags" {
  type    = map(string)
  default = {}
}

variable "aks_oidc_issuer_url" {
  description = "AKS OIDC issuer, for workload identity federation."
  type        = string
}

variable "prometheus_service_account" {
  description = "Kubernetes ServiceAccount of the in-cluster Prometheus (kube-prometheus-stack)."
  type = object({
    namespace = string
    name      = string
  })
  default = {
    namespace = "monitoring"
    name      = "prometheus"
  }
}
