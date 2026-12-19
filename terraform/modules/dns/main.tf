resource "azurerm_dns_zone" "this" {
  name                = var.zone_name
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

# Static public IP for the NGINX ingress controller's LoadBalancer Service.
# Referenced from the HelmRelease via:
#   service.beta.kubernetes.io/azure-load-balancer-resource-group: <resource_group_name>
#   service.beta.kubernetes.io/azure-pip-name: <this name>
resource "azurerm_public_ip" "ingress" {
  name                = "pip-${var.name_prefix}-ingress"
  location            = var.location
  resource_group_name = var.resource_group_name
  allocation_method   = "Static"
  sku                 = "Standard"
  zones               = var.zones
  tags                = var.tags
}

# apex and wildcard records point at the ingress IP (alias records follow the PIP)
resource "azurerm_dns_a_record" "apex" {
  name                = "@"
  zone_name           = azurerm_dns_zone.this.name
  resource_group_name = var.resource_group_name
  ttl                 = 300
  target_resource_id  = azurerm_public_ip.ingress.id
  tags                = var.tags
}

resource "azurerm_dns_a_record" "wildcard" {
  name                = "*"
  zone_name           = azurerm_dns_zone.this.name
  resource_group_name = var.resource_group_name
  ttl                 = 300
  target_resource_id  = azurerm_public_ip.ingress.id
  tags                = var.tags
}

# Optional NS delegation in a parent Azure DNS zone (e.g. example.com -> aks.example.com)
resource "azurerm_dns_ns_record" "delegation" {
  count = var.parent_zone == null ? 0 : 1

  name                = trimsuffix(var.zone_name, ".${var.parent_zone.name}")
  zone_name           = var.parent_zone.name
  resource_group_name = var.parent_zone.resource_group_name
  ttl                 = 3600
  records             = azurerm_dns_zone.this.name_servers
  tags                = var.tags
}

# ---------------------------------------------------------------------------
# cert-manager DNS-01 (Let's Encrypt) via Azure DNS with workload identity.
# Scoped to this zone only; no secrets. HTTP-01 is not used because the NGINX
# ingress redirects HTTP -> HTTPS before a certificate exists.
# ---------------------------------------------------------------------------
resource "azurerm_user_assigned_identity" "cert_manager" {
  name                = "id-${var.name_prefix}-cert-manager"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_federated_identity_credential" "cert_manager" {
  name                      = "aks-cert-manager"
  user_assigned_identity_id = azurerm_user_assigned_identity.cert_manager.id
  issuer                    = var.aks_oidc_issuer_url
  subject                   = "system:serviceaccount:cert-manager:cert-manager"
  audience                  = ["api://AzureADTokenExchange"]
}

resource "azurerm_role_assignment" "cert_manager_dns" {
  scope                = azurerm_dns_zone.this.id
  role_definition_name = "DNS Zone Contributor"
  principal_id         = azurerm_user_assigned_identity.cert_manager.principal_id
  principal_type       = "ServicePrincipal"
}
