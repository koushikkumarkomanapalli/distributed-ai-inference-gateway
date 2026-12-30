// Azure Bicep skeleton (alternative to Terraform).
param location string = resourceGroup().location
resource env 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: 'cae-gateway'
  location: location
  properties: {}
}
// Add Microsoft.App/containerApps (gateway, scale 2-10), Microsoft.Cache/redis,
// Microsoft.DBforPostgreSQL/flexibleServers, Microsoft.EventHub/namespaces (Kafka),
// Microsoft.Insights/components for telemetry.
