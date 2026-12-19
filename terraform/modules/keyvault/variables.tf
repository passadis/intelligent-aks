variable "name" {
  description = "Globally unique Key Vault name (3-24 chars)."
  type        = string
}

variable "location" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "kubelet_object_id" {
  description = "AKS kubelet identity object ID, granted 'Key Vault Secrets User'."
  type        = string
}

variable "additional_secrets_user_object_ids" {
  description = "Other workload identities (name => object ID) that need 'Key Vault Secrets User'."
  type        = map(string)
  default     = {}
}

variable "secrets_officer_principal_ids" {
  description = "Principals that run Terraform (must include the current runner to write secrets)."
  type        = list(string)
}

variable "app_insights_connection_string" {
  type      = string
  sensitive = true
  ephemeral = true
}

variable "app_insights_connection_string_version" {
  type    = number
  default = 1
}

variable "purge_protection_enabled" {
  type    = bool
  default = false
}

variable "soft_delete_retention_days" {
  type    = number
  default = 7
}

variable "tags" {
  type    = map(string)
  default = {}
}
