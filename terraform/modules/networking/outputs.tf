output "vnet_id" {
  value = azurerm_virtual_network.this.id
}

output "aks_subnet_id" {
  value = azurerm_subnet.aks.id
}

output "appgw_subnet_id" {
  value = azurerm_subnet.appgw.id
}

output "private_endpoints_subnet_id" {
  value = azurerm_subnet.private_endpoints.id
}

output "aca_subnet_id" {
  value = azurerm_subnet.aca.id
}

output "subnet_ids" {
  value = {
    "aks-subnet"               = azurerm_subnet.aks.id
    "appgw-subnet"             = azurerm_subnet.appgw.id
    "private-endpoints-subnet" = azurerm_subnet.private_endpoints.id
    "aca-subnet"               = azurerm_subnet.aca.id
  }
}
