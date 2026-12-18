import logging
import os
import sys
import tempfile
from io import BytesIO

import azure.functions as func
from azure.storage.blob import BlobServiceClient

sys.path.append(".")
from scripts.split_valid_invalid import split  # noqa: E402

OUTPUT_CONTAINER = os.environ.get("OUTPUT_CONTAINER", "processed-output")

app = func.FunctionApp()


def _upload(service: BlobServiceClient, blob_name: str, data: bytes) -> None:
    client = service.get_blob_client(container=OUTPUT_CONTAINER, blob=blob_name)
    client.upload_blob(data, overwrite=True)


@app.blob_trigger(arg_name="myblob", path="raw-uploads/{name}", connection="AzureWebJobsStorage")
def stratoflow_pipeline(myblob: func.InputStream) -> None:
    """Validate an uploaded CSV, quarantine bad rows and publish clean rows as Parquet."""
    file_name = os.path.basename(myblob.name)
    stem, _ = os.path.splitext(file_name)
    logging.info("Processing blob: %s", myblob.name)

    try:
        # 1. Persist the upload so the Phase 1 split logic can read it unchanged
        with tempfile.TemporaryDirectory() as tmp:
            temp_path = os.path.join(tmp, file_name)
            with open(temp_path, "wb") as fh:
                fh.write(myblob.read())

            # 2. Validate and split into clean / quarantined rows
            valid, invalid = split(temp_path)

        logging.info("Valid: %d, Invalid: %d", len(valid), len(invalid))
        service = BlobServiceClient.from_connection_string(os.environ["AzureWebJobsStorage"])

        # 3. Quarantine bad rows with their reason codes
        if len(invalid) > 0:
            _upload(service, f"quarantine/{stem}.csv", invalid.to_csv(index=False).encode("utf-8"))
            logging.warning("Quarantined %d invalid rows", len(invalid))

        # 4. Publish valid rows as Parquet for Synapse
        parquet_buffer = BytesIO()
        valid.to_parquet(parquet_buffer, engine="pyarrow", index=False)
        _upload(service, f"{stem}.parquet", parquet_buffer.getvalue())

        logging.info("Processed %d rows -> %s/%s.parquet", len(valid), OUTPUT_CONTAINER, stem)

    except Exception:
        logging.exception("Pipeline failed for %s", myblob.name)
        raise


# ---------------------------------------------------------------------------
# Streaming path: Event Hubs -> validate / dedup / late data -> partitioned Parquet
# ---------------------------------------------------------------------------
import json  # noqa: E402
from datetime import timedelta  # noqa: E402
from typing import List  # noqa: E402

from pipeline.processor import StreamProcessor  # noqa: E402
from pipeline.state import TableStore  # noqa: E402
from pipeline.writers import BlobWriter  # noqa: E402

LAKE_CONTAINER = os.environ.get("LAKE_CONTAINER", "lake")
_processor: StreamProcessor | None = None


def get_processor() -> StreamProcessor:
    """One processor per worker, so per-device ordering state survives between batches."""
    global _processor
    if _processor is None:
        conn = os.environ["AzureWebJobsStorage"]
        _processor = StreamProcessor(
            TableStore(conn, os.environ.get("DEDUP_TABLE", "dedup")),
            BlobWriter(conn, LAKE_CONTAINER),
            allowed_lateness=timedelta(minutes=float(os.environ.get("ALLOWED_LATENESS_MIN", "10"))),
        )
    return _processor


def handle_event_batch(bodies: List[str], processor: StreamProcessor) -> dict:
    result = processor.process_batch(bodies).to_dict()
    logging.info("Batch %s: %s", result["batch_id"], {k: v for k, v in result.items() if k != "files"})
    return result


@app.event_hub_message_trigger(arg_name="events", event_hub_name="%EVENTHUB_NAME%",
                               connection="EVENTHUB_CONNECTION", cardinality="many",
                               consumer_group="%EVENTHUB_CONSUMER_GROUP%")
@app.generic_output_binding(arg_name="signalr", type="signalR", hub_name="stratoflow",
                            connection_string_setting="AzureSignalRConnectionString")
def stratoflow_stream(events: List[func.EventHubEvent], signalr: func.Out[str]) -> None:
    """Process one Event Hubs batch. Raising lets the runtime retry from the last checkpoint."""
    bodies = [e.get_body().decode("utf-8", "replace") for e in events]
    stats = handle_event_batch(bodies, get_processor())
    stats.pop("files", None)
    signalr.set(json.dumps({"target": "batch", "arguments": [stats]}))


@app.route(route="negotiate", auth_level=func.AuthLevel.ANONYMOUS, methods=["POST"])
@app.generic_input_binding(arg_name="connection_info", type="signalRConnectionInfo",
                           hub_name="stratoflow", connection_string_setting="AzureSignalRConnectionString")
def negotiate(req: func.HttpRequest, connection_info: str) -> func.HttpResponse:
    """Hands the dashboard a SignalR connection for live batch stats."""
    return func.HttpResponse(connection_info, mimetype="application/json")
