variable "name_prefix" {
  type = string
}

variable "location" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "zone_name" {
  description = "DNS zone hosting the cluster's ingress hostnames, e.g. aks.example.com."
  type        = string
}

variable "parent_zone" {
  description = "If the parent zone is an Azure DNS zone we can write to, create the NS delegation there."
  type = object({
    name                = string
    resource_group_name = string
  })
  default = null
}

variable "zones" {
  type    = list(string)
  default = ["1", "2", "3"]
}

variable "tags" {
  type    = map(string)
  default = {}
}

variable "aks_oidc_issuer_url" {
  description = "AKS OIDC issuer, for cert-manager workload identity federation."
  type        = string
}
