"""Transcribe and classify audio from Azure Blob Storage creation events."""

import logging

import azure.functions as func

from audio_processing import process_blob

app = func.FunctionApp()


@app.function_name(name="BlobCreated")
@app.event_grid_trigger(arg_name="event")
def blob_created(event: func.EventGridEvent) -> None:
    """Process audio; the Functions extension handles subscription validation."""
    if event.event_type != "Microsoft.Storage.BlobCreated":
        logging.info("Ignoring event id=%s type=%s", event.id, event.event_type)
        return

    # Failures propagate for retries. Transcripts and secrets are not logged.
    process_blob(event.get_json(), event.id)
