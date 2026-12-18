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

variable "dashboard_origins" {
  description = "Origins allowed to open a live SignalR connection"
  type        = list(string)
  default     = ["http://localhost:5173"]
}
