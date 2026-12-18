# Streaming path: Event Hubs ingestion, the lake container, the dedup table and SignalR.

resource "azurerm_eventhub_namespace" "main" {
  name                = var.eventhub_namespace_name
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location
  sku                 = "Basic"
  capacity            = 1
}

resource "azurerm_eventhub" "readings" {
  name                = "readings"
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = var.eventhub_partitions
  message_retention   = 1
}

# Emulator: send only
resource "azurerm_eventhub_authorization_rule" "emulator" {
  name                = "emulator-send"
  namespace_name      = azurerm_eventhub_namespace.main.name
  eventhub_name       = azurerm_eventhub.readings.name
  resource_group_name = azurerm_resource_group.main.name
  listen              = false
  send                = true
  manage              = false
}

# Function: listen only
resource "azurerm_eventhub_authorization_rule" "function" {
  name                = "function-listen"
  namespace_name      = azurerm_eventhub_namespace.main.name
  eventhub_name       = azurerm_eventhub.readings.name
  resource_group_name = azurerm_resource_group.main.name
  listen              = true
  send                = false
  manage              = false
}

resource "azurerm_storage_container" "lake" {
  name                  = "lake"
  storage_account_name  = azurerm_storage_account.main.name
  container_access_type = "private"
}

resource "azurerm_storage_table" "dedup" {
  name                 = "dedup"
  storage_account_name = azurerm_storage_account.main.name
}

resource "azurerm_signalr_service" "live" {
  name                = var.signalr_name
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location

  sku {
    name     = "Free_F1"
    capacity = 1
  }

  service_mode = "Serverless"

  cors {
    allowed_origins = var.dashboard_origins
  }
}

output "emulator_connection_string" {
  value     = azurerm_eventhub_authorization_rule.emulator.primary_connection_string
  sensitive = true
}

output "function_eventhub_connection_string" {
  value     = azurerm_eventhub_authorization_rule.function.primary_connection_string
  sensitive = true
}

output "signalr_connection_string" {
  value     = azurerm_signalr_service.live.primary_connection_string
  sensitive = true
}
