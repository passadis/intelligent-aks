output "zone_id" {
  value = azurerm_dns_zone.this.id
}

output "zone_name" {
  value = azurerm_dns_zone.this.name
}

output "name_servers" {
  value = azurerm_dns_zone.this.name_servers
}

output "ingress_public_ip" {
  value = azurerm_public_ip.ingress.ip_address
}

output "ingress_public_ip_name" {
  value = azurerm_public_ip.ingress.name
}

output "cert_manager_identity_client_id" {
  value = azurerm_user_assigned_identity.cert_manager.client_id
}

output "resource_group_name" {
  value = var.resource_group_name
}
