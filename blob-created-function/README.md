# Blob created handler

`BlobCreated` uses an **Event Grid trigger**, with the Event Grid event schema.
It accepts `Microsoft.Storage.BlobCreated`, downloads audio, transcribes it using Azure
OpenAI, and classifies the transcript as `scam`, `doctor_appointment_reminder`, or
`unknown`. Results are saved as JSON blobs in a separate container.
The Functions Event Grid extension handles subscription validation.

## Configure audio processing

Create a private `audio-results` container in the **same storage account** as the
input audio container. Configure these in your Azure Function App's **Settings >
Environment variables > App settings**, then save and redeploy from VS Code:

| Setting | Value |
| --- | --- |
| `AUDIO_INPUT_CONTAINER` | Your existing audio upload container name |
| `AUDIO_RESULTS_CONTAINER` | `audio-results` (must differ from input) |
| `AUDIO_STORAGE_ACCOUNT_URL` | `https://YOUR-STORAGE-ACCOUNT.blob.core.windows.net` |
| `AZURE_OPENAI_ENDPOINT` | `https://sailesh-baidya-2171-resource.openai.azure.com/` |
| `AZURE_OPENAI_API_VERSION` | `2024-02-01` for the Whisper integration |
| `AZURE_OPENAI_TRANSCRIPTION_DEPLOYMENT` | Your deployed Whisper deployment name |
| `AZURE_OPENAI_CLASSIFICATION_DEPLOYMENT` | Your deployed chat model name, supporting Chat Completions and JSON mode |

Deployment names are the names assigned in Azure, not necessarily model names.
The endpoint alone does not create or select model deployments. If using another
transcription model, set an API version supported by both deployments.

For authentication, enable the Function App's system-assigned managed identity and
grant it **Storage Blob Data Contributor** on this storage account and **Cognitive
Services OpenAI User** on the Azure OpenAI resource. Allow time for permissions to
propagate. Local development uses `DefaultAzureCredential`, for example an `az login`
identity with the same roles.

Alternatively, set `AUDIO_STORAGE_CONNECTION_STRING` for the source storage account
and `AZURE_OPENAI_API_KEY` for the Azure OpenAI resource in App settings. The connection
string replaces `AUDIO_STORAGE_ACCOUNT_URL`; it is deliberately separate from
`AzureWebJobsStorage`, which may refer to a different host storage account. Do not
commit secrets. `local.settings.json` is only for local runs and is not published.

Upload `.wav`, `.mp3`, `.m4a`, `.flac`, `.mp4`, `.mpeg`, `.mpga`, `.ogg`, or `.webm`
audio up to 25 MB. Unsupported extensions are ignored; empty/oversized audio gets a
JSON result with `status: skipped`. No automatic conversion or splitting is performed.

Classification accepts at most 12,000 UTF-8 bytes of transcript, including whitespace.
The serialized user JSON is also limited to 12,032 UTF-8 bytes to bound escaping.
Use a non-reasoning chat deployment supporting `max_tokens`, JSON mode, and at least
a 16,384-token context window. This conservative byte budget leaves room for the
prompt, message framing, JSON escaping, and output without a model-specific tokenizer.
Longer transcripts produce a durable `status: skipped` result with the observed
`transcript_bytes` and `max_transcript_bytes`; no chat request is made and the full
transcript is not saved. The transcript is not truncated, since omitted speech could
change the category. Transcription still runs to determine the transcript length.
Classification output is capped at 256 tokens, and reasons at 400 characters.
Incomplete output or an oversized reason is rejected rather than saved as completed.

Each completed result in `audio-results/<revision-hash>.json` includes:

```json
{
  "status": "completed",
  "source": {"container": "uploads", "blob": "message.wav", "etag": "..."},
  "transcript": "This is a reminder of your doctor appointment tomorrow at 10 AM.",
  "classification": {
    "category": "doctor_appointment_reminder",
    "reason": "The message reminds the recipient of an upcoming medical appointment."
  }
}
```

The source container/name/ETag determine the output name. Sequential duplicate events
reuse completed results. Before processing, a worker leases
`audio-results/claims/<revision-hash>.lock` and checks for a result again. Concurrent
deliveries that find a live lease fail for delivery retry without making AI calls.
The lease lasts 60 seconds and renews every 15 seconds while processing; it is
also renewed before each service attempt. Normal completion and failures release
the lease. A killed worker's lease expires within 60 seconds of its last renewal.
Ownership uncertainty stops further service calls.
Transient renewal errors retry with bounded backoff while the last confirmed lease
has enough time remaining. A monotonic deadline starts at the beginning of each
successful acquisition/renewal request, reserves a 10-second safety margin, and
requires another 15 seconds for request timeouts before starting any renewal attempt.
Foreground calls wait for background renewal recovery and proceed only after a
successful renewal. Ownership conflicts, permanent errors, exhausted time budgets,
and renewal responses arriving after the safety deadline permanently stop that worker.
Lock blobs remain in place; do not delete them or break live leases while workers run. No additional container
or settings are required; the existing storage identity needs blob lease permissions
(included in Storage Blob Data Contributor).

This excludes concurrent workers while the lease is maintained. A process paused
past lease expiry or an in-flight AI request during lease loss can still overlap a
recovery worker: Azure OpenAI does not enforce this storage lease. It also does not
eliminate repeated API calls after ambiguous responses or crashes before saving.
Deploy this version to all workers before relying on exclusion; older workers do
not honor claims. Superseded blob events are skipped so old events do not
classify newer audio. Service failures propagate for Event Grid retries. Keep the
Event Grid subject filter scoped to the input container; results are also ignored
by the handler to prevent loops.

`unknown` covers unrelated, ambiguous, or empty transcripts. Classification assesses
message content; it cannot verify caller identity. Transcripts are stored in the
private results container, never deliberately logged by the handler.

Run the mocked pipeline checks (no Azure calls) from this directory:

Workflow logs include the Event Grid `event_id`, stage start/finish, `elapsed_ms`,
audio size, transcript character count, classification category, and result blob
hash. Failed stages log the exception type and re-raise for retries; exception
bodies, transcripts, classification explanations, and credentials are not included
in these application logs. View them in Function App Log stream or Application
Insights traces and filter by `event_id`. A finished workflow can also mean an
ignored event; look for `Audio processing status=completed` for a saved result.

Error logs also include `http_status`, `error_code`, `service_request_id` when
available, a troubleshooting `hint`, and `stack` entries containing file names,
line numbers, and function names. Missing configuration logs the setting name.
Expected blob replacements and concurrent result writes are informational events.
The original exception still propagates for retry, so Azure's own exception
telemetry may contain additional SDK diagnostics beyond these application logs.

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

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

Uploading to Azurite does not emit Azure Event Grid events. The supplied text-file
sample checks that non-audio events are ignored. To test real processing, POST an
event with the actual uploaded audio URL and ETag, using configured storage and AI
credentials. Successful transcription still calls Azure OpenAI.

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

Service operations use `retries.call_with_retry`: up to three total attempts for
connection errors, timeouts, HTTP 408/429, and HTTP 5xx. Metadata reads, result
lookups, downloads, transcription, classification, and result uploads each retry
independently. SDK retries are disabled to avoid multiplying attempts. Delays use
exponential backoff with jitter (starting at one second, capped at 30 seconds)
and honor service retry hints within that bound. Longer requested delays and
exhausted failures propagate for event delivery handling. Authentication,
validation, and blob conflict/version errors are not retried by this helper.

Upload retries reuse the completed result in memory and keep `overwrite=False`;
an existing output is treated as success by the handler. A process crash before
persisting the result can still cause AI calls to repeat on a later invocation.
AI retries can also repeat a request whose response was lost and incur extra cost.
These retries do not provide durable checkpoints or exactly-once API execution.

References: [Event Grid trigger](https://learn.microsoft.com/en-us/azure/azure-functions/functions-bindings-event-grid-trigger),
[local testing and subscriptions](https://learn.microsoft.com/en-us/azure/azure-functions/event-grid-how-tos),
[Consumption hosting](https://learn.microsoft.com/en-us/azure/azure-functions/consumption-plan).
