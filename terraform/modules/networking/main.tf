resource "azurerm_virtual_network" "this" {
  name                = "vnet-${var.name_prefix}"
  location            = var.location
  resource_group_name = var.resource_group_name
  address_space       = [var.vnet_cidr]
  tags                = var.tags
}

# ---------------------------------------------------------------------------
# Subnets
# ---------------------------------------------------------------------------
resource "azurerm_subnet" "aks" {
  name                            = "aks-subnet"
  resource_group_name             = var.resource_group_name
  virtual_network_name            = azurerm_virtual_network.this.name
  address_prefixes                = [var.aks_subnet_cidr]
  default_outbound_access_enabled = false # AKS egress goes through its Standard LB
}

resource "azurerm_subnet" "appgw" {
  name                            = "appgw-subnet"
  resource_group_name             = var.resource_group_name
  virtual_network_name            = azurerm_virtual_network.this.name
  address_prefixes                = [var.appgw_subnet_cidr]
  default_outbound_access_enabled = false
}

resource "azurerm_subnet" "private_endpoints" {
  name                              = "private-endpoints-subnet"
  resource_group_name               = var.resource_group_name
  virtual_network_name              = azurerm_virtual_network.this.name
  address_prefixes                  = [var.private_endpoints_subnet_cidr]
  default_outbound_access_enabled   = false
  private_endpoint_network_policies = "Enabled" # make NSG rules apply to private endpoints
}

# Container Apps environment of the out-of-cluster agents (internal: private IP only).
# Delegated to Microsoft.App; a workload-profiles environment needs at least a /27.
resource "azurerm_subnet" "aca" {
  name                 = "aca-subnet"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = [var.aca_subnet_cidr]

  delegation {
    name = "container-apps"
    service_delegation {
      name    = "Microsoft.App/environments"
      actions = ["Microsoft.Network/virtualNetworks/subnets/join/action"]
    }
  }
}

# ---------------------------------------------------------------------------
# NSG: aks-subnet
# Only ingress HTTP/HTTPS from the Internet (NGINX ingress public LB). Intra-VNet
# and Azure LB health probes are covered by the platform default rules
# (AllowVnetInBound / AllowAzureLoadBalancerInBound); everything else is denied.
# ---------------------------------------------------------------------------
resource "azurerm_network_security_group" "aks" {
  name                = "nsg-${var.name_prefix}-aks"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_network_security_rule" "aks_allow_http_https" {
  name                        = "Allow-Internet-HTTP-HTTPS-Inbound"
  description                 = "Public traffic to the NGINX ingress load balancer"
  priority                    = 100
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_address_prefix       = "Internet"
  source_port_range           = "*"
  destination_address_prefix  = "*"
  destination_port_ranges     = ["80", "443"]
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.aks.name
}

# NOTE: no explicit "deny Internet" rule here. A custom deny (priority < 65001) also
# blocks the Azure LB health probes (168.63.129.16), which makes the LB drop all
# ingress traffic. The platform default DenyAllInBound (65500) already denies every
# other Internet flow AFTER AllowAzureLoadBalancerInBound (65001).

# ---------------------------------------------------------------------------
# NSG: appgw-subnet (reserved for Application Gateway / WAF)
# GatewayManager infrastructure ports are mandatory for App Gateway v2.
# ---------------------------------------------------------------------------
resource "azurerm_network_security_group" "appgw" {
  name                = "nsg-${var.name_prefix}-appgw"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_network_security_rule" "appgw_gateway_manager" {
  name                        = "Allow-GatewayManager-Inbound"
  priority                    = 100
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_address_prefix       = "GatewayManager"
  source_port_range           = "*"
  destination_address_prefix  = "*"
  destination_port_range      = "65200-65535"
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.appgw.name
}

resource "azurerm_network_security_rule" "appgw_http_https" {
  name                        = "Allow-Internet-HTTP-HTTPS-Inbound"
  priority                    = 110
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_address_prefix       = "Internet"
  source_port_range           = "*"
  destination_address_prefix  = "*"
  destination_port_ranges     = ["80", "443"]
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.appgw.name
}

resource "azurerm_network_security_rule" "appgw_azure_lb" {
  name                        = "Allow-AzureLoadBalancer-Inbound"
  priority                    = 120
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "*"
  source_address_prefix       = "AzureLoadBalancer"
  source_port_range           = "*"
  destination_address_prefix  = "*"
  destination_port_range      = "*"
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.appgw.name
}

# ---------------------------------------------------------------------------
# NSG: private-endpoints-subnet
# Only HTTPS from the AKS subnet; all other VNet and Internet traffic denied.
# ---------------------------------------------------------------------------
resource "azurerm_network_security_group" "private_endpoints" {
  name                = "nsg-${var.name_prefix}-pe"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_network_security_rule" "pe_allow_aks_https" {
  name                        = "Allow-AKS-HTTPS-Inbound"
  priority                    = 100
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_address_prefix       = var.aks_subnet_cidr
  source_port_range           = "*"
  destination_address_prefix  = var.private_endpoints_subnet_cidr
  destination_port_range      = "443"
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.private_endpoints.name
}

resource "azurerm_network_security_rule" "pe_deny_all" {
  name                        = "Deny-All-Inbound"
  priority                    = 4000
  direction                   = "Inbound"
  access                      = "Deny"
  protocol                    = "*"
  source_address_prefix       = "*"
  source_port_range           = "*"
  destination_address_prefix  = "*"
  destination_port_range      = "*"
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.private_endpoints.name
}

# ---------------------------------------------------------------------------
# Associations
# ---------------------------------------------------------------------------
resource "azurerm_subnet_network_security_group_association" "aks" {
  subnet_id                 = azurerm_subnet.aks.id
  network_security_group_id = azurerm_network_security_group.aks.id
}

resource "azurerm_subnet_network_security_group_association" "appgw" {
  subnet_id                 = azurerm_subnet.appgw.id
  network_security_group_id = azurerm_network_security_group.appgw.id
}

resource "azurerm_subnet_network_security_group_association" "private_endpoints" {
  subnet_id                 = azurerm_subnet.private_endpoints.id
  network_security_group_id = azurerm_network_security_group.private_endpoints.id
}

# ---------------------------------------------------------------------------
# NSG: aca-subnet
# HTTPS from the AKS subnet (Prometheus scrapes the agents' /metrics; pods are SNATed to
# node IPs with Azure CNI Overlay) and traffic inside the subnet (Container Apps
# infrastructure); other VNet traffic is denied. Azure LB probes keep the platform default.
# ---------------------------------------------------------------------------
resource "azurerm_network_security_group" "aca" {
  name                = "nsg-${var.name_prefix}-aca"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_network_security_rule" "aca_allow_aks_https" {
  name = "Allow-AKS-HTTPS-Inbound"
  # 31443 is the environment's edge proxy behind the internal load balancer (workload profiles)
  description                 = "Cluster (Prometheus) to the agents' internal ingress"
  priority                    = 100
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_address_prefix       = var.aks_subnet_cidr
  source_port_range           = "*"
  destination_address_prefix  = var.aca_subnet_cidr
  destination_port_ranges     = ["443", "31443"]
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.aca.name
}

resource "azurerm_network_security_rule" "aca_allow_lb_probes" {
  name                        = "Allow-AzureLoadBalancer-Inbound"
  description                 = "Internal load balancer health probes to the environment's edge proxy"
  priority                    = 120
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_address_prefix       = "AzureLoadBalancer"
  source_port_range           = "*"
  destination_address_prefix  = var.aca_subnet_cidr
  destination_port_range      = "30000-32767"
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.aca.name
}

resource "azurerm_network_security_rule" "aca_allow_intra_subnet" {
  name                        = "Allow-Intra-Subnet-Inbound"
  description                 = "Container Apps environment infrastructure"
  priority                    = 110
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "*"
  source_address_prefix       = var.aca_subnet_cidr
  source_port_range           = "*"
  destination_address_prefix  = var.aca_subnet_cidr
  destination_port_range      = "*"
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.aca.name
}

resource "azurerm_network_security_rule" "aca_deny_vnet" {
  name                        = "Deny-Other-VNet-Inbound"
  priority                    = 4000
  direction                   = "Inbound"
  access                      = "Deny"
  protocol                    = "*"
  source_address_prefix       = "VirtualNetwork"
  source_port_range           = "*"
  destination_address_prefix  = "*"
  destination_port_range      = "*"
  resource_group_name         = var.resource_group_name
  network_security_group_name = azurerm_network_security_group.aca.name
}

resource "azurerm_subnet_network_security_group_association" "aca" {
  subnet_id                 = azurerm_subnet.aca.id
  network_security_group_id = azurerm_network_security_group.aca.id
}
