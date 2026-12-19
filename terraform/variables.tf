variable "resource_group_name" {
  default = "stratoflow-rg"
}

variable "location" {
  default = "eastasia"
}

variable "storage_account_name" {
  default = "stratoflowdata"
}

variable "synapse_workspace_name" {
  default = "stratoflow-ws"
}

variable "sql_admin_login" {
  default = "sqladmin"
}

variable "sql_admin_password" {
  sensitive = true
}
variable "eventhub_namespace_name" {
  default = "stratoflow-ehns"
}

variable "eventhub_partitions" {
  description = "Basic tier allows up to 32; 4 is plenty for the emulator's load tests"
  default     = 4
}

variable "signalr_name" {
  default = "stratoflow-live"
}

variable "signalr_sku" {
  description = "Free_F1 (about 20k messages a day) or Standard_S1"
  default     = "Free_F1"
}

variable "dashboard_origins" {
  description = "Origins allowed to open a live SignalR connection. Add the deployed dashboard URL, e.g. -var 'dashboard_origins=[\"https://<app>.azurestaticapps.net\"]'"
  type        = list(string)
  default     = ["http://localhost:5173"]
}

variable "function_app_name" {
  description = "Globally unique name; becomes <name>.azurewebsites.net"
  default     = "stratoflow-fn"
}

variable "dashboard_app_name" {
  default = "stratoflow-dashboard"
}
