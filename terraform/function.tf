# The Function App that runs both pipelines (blob trigger and Event Hubs trigger),
# with every setting wired from the resources it uses, so nothing is set by hand.

resource "azurerm_service_plan" "functions" {
  name                = "${var.function_app_name}-plan"
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location
  os_type             = "Linux"
  sku_name            = "Y1" # Consumption: pay per execution, scales to zero
}

resource "azurerm_application_insights" "functions" {
  name                 = "${var.function_app_name}-insights"
  resource_group_name  = azurerm_resource_group.main.name
  location             = var.location
  application_type     = "web"
  daily_data_cap_in_gb = 0.5 # 0.1 was hit within minutes of a load test and silently dropped every log
  retention_in_days    = 30

  lifecycle {
    # Azure attaches a Log Analytics workspace to every new Application Insights
    # resource and refuses to detach it; let it manage that link.
    ignore_changes = [workspace_id]
  }
}

resource "azurerm_linux_function_app" "main" {
  name                       = var.function_app_name
  resource_group_name        = azurerm_resource_group.main.name
  location                   = var.location
  service_plan_id            = azurerm_service_plan.functions.id
  storage_account_name       = azurerm_storage_account.main.name
  storage_account_access_key = azurerm_storage_account.main.primary_access_key
  https_only                 = true

  site_config {
    application_insights_connection_string = azurerm_application_insights.functions.connection_string

    application_stack {
      python_version = "3.11"
    }

    cors {
      allowed_origins = local.dashboard_origins
    }
  }

  app_settings = {
    EVENTHUB_NAME                = azurerm_eventhub.readings.name
    EVENTHUB_CONNECTION          = azurerm_eventhub_authorization_rule.function.primary_connection_string
    EVENTHUB_CONSUMER_GROUP      = "$Default"
    AzureSignalRConnectionString = azurerm_signalr_service.live.primary_connection_string
    LAKE_CONTAINER               = azurerm_storage_container.lake.name
    DEDUP_TABLE                  = azurerm_storage_table.dedup.name
    OUTPUT_CONTAINER             = azurerm_storage_container.processed_output.name
    ALLOWED_LATENESS_MIN         = "10"
  }

  lifecycle {
    # `func azure functionapp publish` manages these after the first deploy
    ignore_changes = [app_settings["WEBSITE_RUN_FROM_PACKAGE"], app_settings["SCM_DO_BUILD_DURING_DEPLOYMENT"]]
  }
}

output "function_app_name" {
  value = azurerm_linux_function_app.main.name
}

output "function_app_url" {
  value = "https://${azurerm_linux_function_app.main.default_hostname}"
}
