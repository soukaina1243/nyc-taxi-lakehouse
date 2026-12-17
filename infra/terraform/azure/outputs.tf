output "storage_account_name" {
  value = azurerm_storage_account.lakehouse.name
}

output "filesystem_name" {
  value = azurerm_storage_data_lake_gen2_filesystem.lakehouse.name
}

output "primary_access_key" {
  value     = azurerm_storage_account.lakehouse.primary_access_key
  sensitive = true
}
