variable "name_prefix" {
  description = "Prefix for resource names, e.g. smartaks-dev."
  type        = string
}

variable "location" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "vnet_cidr" {
  type = string
}

variable "aks_subnet_cidr" {
  description = "Node subnet. With Azure CNI Overlay pods do not consume VNet IPs, so a /22 is plenty."
  type        = string
}

variable "appgw_subnet_cidr" {
  type = string
}

variable "private_endpoints_subnet_cidr" {
  type = string
}

variable "aca_subnet_cidr" {
  description = "Container Apps environment (out-of-cluster agents), delegated to Microsoft.App; /27 or larger."
  type        = string
}

variable "tags" {
  type    = map(string)
  default = {}
}
