# Blob created handler

`BlobCreated` uses an **Event Grid trigger**, with the Event Grid event schema.
It accepts `Microsoft.Storage.BlobCreated`, validates the blob URL, and logs metadata.
It does not download or modify blobs yet. Add processing in `function_app.py`.
The Functions Event Grid extension handles subscription validation.

## Run locally (PowerShell)

Install Python 3.12, Azure Functions Core Tools v4, and Azurite. Run these commands
from this directory (the Python SDK also supports the installed Python 3.10 for local checks):

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item local.settings.json.example local.settings.json
.\.venv\Scripts\Activate.ps1
func start
```

Start Azurite in another terminal before `func start`. Alternatively set
`AzureWebJobsStorage` in `local.settings.json` to a real host storage connection string.
Local settings are ignored by Git and deployment.

With the host running, submit the sample from a separate terminal in this directory:

```powershell
Invoke-RestMethod -Method Post `
  -Uri 'http://localhost:7071/runtime/webhooks/eventgrid?functionName=BlobCreated' `
  -ContentType 'application/json' `
  -Headers @{ 'aeg-event-type' = 'Notification' } `
  -Body (Get-Content samples/blob-created.json -Raw)
```

Uploading to Azurite does not emit Azure Event Grid events; the sample POST tests
the event handler locally.

## Deploy later

Create an Azure Functions **v4**, **Python 3.12**, Linux app on a Consumption plan
with host storage configured. Python runs on Linux in Azure. Classic Linux
Consumption retires September 30, 2028; Flex Consumption is also compatible with
this Event Grid handler and is the recommended choice for new Linux apps.
Choose the hosting plan when provisioning the Azure resources.

From this directory, publish to the provisioned app:

```powershell
func azure functionapp publish <function-app-name>
```

No Azure resources are provisioned by this scaffold.

## Connect Blob Storage events after deployment

Use a StorageV2 account and an existing container. In the storage account's
**Events** page create an event subscription with:

- Event schema: **Event Grid Schema**.
- Event type: **Blob Created** (`Microsoft.Storage.BlobCreated`).
- Endpoint type: **Azure Function**, selecting this app's **BlobCreated** function.
- Subject begins with: `/blobServices/default/containers/<container-name>/blobs/`.

Alternatively, with Azure CLI installed and authenticated, use PowerShell:

```powershell
$storageId = az storage account show --resource-group <storage-resource-group> --name <storage-account-name> --query id --output tsv
$appId = az functionapp show --resource-group <app-resource-group> --name <function-app-name> --query id --output tsv
az eventgrid event-subscription create `
  --name blob-created-handler `
  --source-resource-id $storageId `
  --endpoint-type azurefunction `
  --endpoint "$appId/functions/BlobCreated" `
  --event-delivery-schema EventGridSchema `
  --included-event-types Microsoft.Storage.BlobCreated `
  --subject-begins-with '/blobServices/default/containers/<container-name>/blobs/'
```

Replace all angle-bracket placeholders first. The source storage account can be
different from the function's host storage. This trigger needs no source storage
connection string; accessing blob contents later will require storage authorization.

Upload a blob to the selected container and check function logs/Application Insights.
BlobCreated also fires when a blob is replaced. Delivery can be duplicated or arrive
out of order; make future side effects idempotent and configure dead-letter storage
for failed deliveries when enabling the production subscription.

References: [Event Grid trigger](https://learn.microsoft.com/en-us/azure/azure-functions/functions-bindings-event-grid-trigger),
[local testing and subscriptions](https://learn.microsoft.com/en-us/azure/azure-functions/event-grid-how-tos),
[Consumption hosting](https://learn.microsoft.com/en-us/azure/azure-functions/consumption-plan).
