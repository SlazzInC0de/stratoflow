# The dashboard, hosted on Azure Static Web Apps (Free tier). Its URL is added to
# the CORS lists of the Function App (negotiate) and SignalR automatically.
resource "azurerm_static_web_app" "dashboard" {
  name                = var.dashboard_app_name
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location # eastasia: one of the regions Static Web Apps supports
  sku_tier            = "Free"
  sku_size            = "Free"
}

locals {
  dashboard_origins = concat(var.dashboard_origins, ["https://${azurerm_static_web_app.dashboard.default_host_name}"])
}

output "dashboard_url" {
  value = "https://${azurerm_static_web_app.dashboard.default_host_name}"
}

output "dashboard_deploy_token" {
  value     = azurerm_static_web_app.dashboard.api_key
  sensitive = true
}
