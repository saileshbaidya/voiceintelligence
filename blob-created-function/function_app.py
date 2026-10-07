"""Event Grid entry point for Azure Blob Storage creation events."""

import logging
from urllib.parse import urlsplit

import azure.functions as func

app = func.FunctionApp()


@app.function_name(name="BlobCreated")
@app.event_grid_trigger(arg_name="event")
def blob_created(event: func.EventGridEvent) -> None:
    """Handle blob metadata; the Functions extension handles subscription validation."""
    if event.event_type != "Microsoft.Storage.BlobCreated":
        logging.info("Ignoring event id=%s type=%s", event.id, event.event_type)
        return

    data = event.get_json()
    blob_url = data.get("url")
    if not isinstance(blob_url, str) or not blob_url:
        raise ValueError("BlobCreated event data must contain a non-empty url")

    # Exclude query strings (which may contain SAS credentials) from logs.
    parsed_url = urlsplit(blob_url)
    logging.info(
        "Blob created: event_id=%s subject=%s blob=%s%s content_type=%s size=%s etag=%s",
        event.id,
        event.subject,
        parsed_url.netloc,
        parsed_url.path,
        data.get("contentType"),
        data.get("contentLength"),
        data.get("eTag"),
    )
    # Add blob processing here. Let failures propagate so Event Grid can retry.
    # Make side effects idempotent: Event Grid can deliver an event more than once.
