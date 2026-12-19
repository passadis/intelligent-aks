variable "name" {
  description = "Globally unique, alphanumeric registry name."
  type        = string
}

variable "location" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "kubelet_object_id" {
  description = "Object ID of the AKS kubelet managed identity (granted AcrPull)."
  type        = string
}

variable "push_principal_ids" {
  description = "Principals allowed to push images (e.g. the GitHub Actions OIDC service principal)."
  type        = list(string)
  default     = []
}

variable "tags" {
  type    = map(string)
  default = {}
}
