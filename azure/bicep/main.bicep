@description('Globally unique lowercase name for the ADLS Gen2 storage account.')
@minLength(3)
@maxLength(24)
param storageAccountName string

@description('Prefix for the Databricks access connector.')
@minLength(3)
@maxLength(20)
param resourcePrefix string = 'retailpulse'

param location string = resourceGroup().location

var storageBlobDataContributorRoleId = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'

resource storageAccount 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    accessTier: 'Hot'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
  }
}

resource landing 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  name: '${storageAccount.name}/default/landing'
  properties: {
    publicAccess: 'None'
  }
}

resource lakehouse 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  name: '${storageAccount.name}/default/lakehouse'
  properties: {
    publicAccess: 'None'
  }
}

resource accessConnector 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: '${resourcePrefix}-access-connector'
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {}
}

resource storageRoleAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storageAccount.id, accessConnector.id, storageBlobDataContributorRoleId)
  scope: storageAccount
  properties: {
    principalId: accessConnector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId(
      'Microsoft.Authorization/roleDefinitions',
      storageBlobDataContributorRoleId
    )
  }
}

output storageAccountName string = storageAccount.name
output accessConnectorResourceId string = accessConnector.id
output landingRoot string = 'abfss://landing@${storageAccount.name}.dfs.core.windows.net/retailpulse/raw'
output lakehouseRoot string = 'abfss://lakehouse@${storageAccount.name}.dfs.core.windows.net/retailpulse'
