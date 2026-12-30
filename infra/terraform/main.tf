# Azure skeleton: Container Apps + Azure Cache for Redis + PostgreSQL Flexible Server.
# Local development does not require this; synthetic demo runs with docker-compose.
terraform { required_providers { azurerm = { source = "hashicorp/azurerm" } } }
provider "azurerm" { features {} }
variable "location" { default = "centralindia" }
resource "azurerm_resource_group" "gw" { name = "rg-inference-gateway" location = var.location }
resource "azurerm_container_app_environment" "env" {
  name = "cae-gateway" location = var.location resource_group_name = azurerm_resource_group.gw.name
}
# Add: azurerm_container_app (gateway image, min_replicas=2, max_replicas=10),
# azurerm_redis_cache, azurerm_postgresql_flexible_server, azurerm_eventhub (Kafka-compatible),
# azurerm_application_insights for OpenTelemetry traces/metrics/logs.
