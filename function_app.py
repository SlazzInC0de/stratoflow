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

from datetime import datetime, timezone  # noqa: E402

from pipeline.processor import StreamProcessor, batch_id_for  # noqa: E402
from pipeline.state import TableStore  # noqa: E402
from pipeline.writers import BlobWriter  # noqa: E402

LAKE_CONTAINER = os.environ.get("LAKE_CONTAINER", "lake")

# The Azure SDK logs every HTTP request at INFO. With ~150 Table calls per batch that
# filled the Application Insights daily cap and hid every log we actually needed.
for _name in ("azure", "azure.core.pipeline.policies.http_logging_policy", "urllib3"):
    logging.getLogger(_name).setLevel(logging.WARNING)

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


def handle_event_batch(bodies: List[str], processor: StreamProcessor,
                       delivery_ids: List[tuple] | None = None) -> dict:
    result = processor.process_batch(bodies, delivery_ids=delivery_ids).to_dict()
    logging.info("Batch %s: %s", result["batch_id"], {k: v for k, v in result.items() if k != "files"})
    return result


MAX_RETRIES = 5


def park_failed_batch(bodies: List[str], error: BaseException) -> str | None:
    """Last resort once retries are used up: keep the raw batch so it can be replayed.
    Event Hubs moves its checkpoint past a batch that keeps failing, so without this
    the batch would be gone."""
    try:
        batch_id = batch_id_for(bodies)
        path = f"failed_batches/date={datetime.now(timezone.utc):%Y-%m-%d}/part-{batch_id}.jsonl"
        lines = [json.dumps({"error": repr(error)[:500], "raw": b}) for b in bodies]
        BlobWriter(os.environ["AzureWebJobsStorage"], LAKE_CONTAINER).write(path, ("\n".join(lines) + "\n").encode())
        return path
    except Exception:  # noqa: BLE001 - nothing else we can do; the error below is still raised
        logging.exception("Could not park failed batch")
        return None


def describe_events(events: List[func.EventHubEvent]) -> dict:
    """Where this batch sits in Event Hubs: partition and sequence-number range.
    Comparing these ranges across invocations shows whether any batch was never delivered."""
    seqs = [s for s in (getattr(e, "sequence_number", None) for e in events) if s is not None]
    partition = None
    try:
        meta = getattr(events[0], "metadata", None) or {}
        ctx = meta.get("PartitionContext") or {}
        if isinstance(ctx, str):
            ctx = json.loads(ctx)
        partition = ctx.get("PartitionId")
    except Exception:  # noqa: BLE001 - diagnostics only
        partition = None
    return {"partition": partition, "first_seq": min(seqs) if seqs else None,
            "last_seq": max(seqs) if seqs else None, "count": len(events)}


def record_delivery(info: dict, attempt: int) -> None:
    """Write a tiny audit blob per delivery, independent of Application Insights."""
    try:
        now = datetime.now(timezone.utc)
        name = (f"audit/date={now:%Y-%m-%d}/p{info['partition']}-{info['first_seq']}-{info['last_seq']}"
                f"-a{attempt}.json")
        body = dict(info, attempt=attempt, received_at=now.isoformat())
        BlobWriter(os.environ["AzureWebJobsStorage"], LAKE_CONTAINER).write(name, json.dumps(body).encode())
    except Exception:  # noqa: BLE001 - diagnostics must never fail the batch
        logging.warning("Could not write delivery audit", exc_info=True)


@app.event_hub_message_trigger(arg_name="events", event_hub_name="%EVENTHUB_NAME%",
                               connection="EVENTHUB_CONNECTION", cardinality="many",
                               consumer_group="%EVENTHUB_CONSUMER_GROUP%",
                               # Raw bytes: without this the host tries to parse each body as JSON,
                               # and one truncated packet fails the whole batch before our code runs.
                               data_type=func.DataType.BINARY)
@app.retry(strategy="exponential_backoff", max_retry_count=str(MAX_RETRIES),
           minimum_interval="00:00:02", maximum_interval="00:01:00")
@app.generic_output_binding(arg_name="signalr", type="signalR", hub_name="stratoflow",
                            connection_string_setting="AzureSignalRConnectionString")
def stratoflow_stream(events: List[func.EventHubEvent], signalr: func.Out[str], context: func.Context) -> None:
    """Process one Event Hubs batch.

    Event Hubs does not redeliver a batch whose function failed: the checkpoint
    moves on. So a failure is retried here up to MAX_RETRIES times (safe, since
    the processor is idempotent), and if it still fails the raw batch is parked
    under failed_batches/ for `pipeline.replay_dlq` before the error is raised.
    """
    bodies = [e.get_body().decode("utf-8", "replace") for e in events]
    retry = getattr(context, "retry_context", None)
    attempt = (retry.retry_count if retry else 0) + 1
    info = describe_events(events)
    logging.info("Delivery partition=%s seq=%s-%s count=%d attempt=%d",
                 info["partition"], info["first_seq"], info["last_seq"], info["count"], attempt)
    record_delivery(info, attempt)
    try:
        seqs = [getattr(e, "sequence_number", None) for e in events]
        ids = ([(f"p{info['partition']}", s) for s in seqs]
               if info["partition"] is not None and None not in seqs else None)
        stats = handle_event_batch(bodies, get_processor(), ids)
        logging.info("Committed partition=%s seq=%s-%s landed=%s dead=%s dups=%s",
                     info["partition"], info["first_seq"], info["last_seq"],
                     stats.get("landed"), stats.get("dead_lettered"), stats.get("duplicates"))
    except Exception as err:
        logging.exception("Batch of %d events failed on attempt %d of %d", len(bodies), attempt, MAX_RETRIES + 1)
        if attempt > MAX_RETRIES:
            parked = park_failed_batch(bodies, err)
            logging.error("Retries exhausted; raw batch parked at %s", parked)
        raise
    stats.pop("files", None)
    try:
        signalr.set(json.dumps({"target": "batch", "arguments": [stats]}))
    except Exception:  # noqa: BLE001 - live stats are best effort, the data is already safe
        logging.warning("Could not publish batch stats to SignalR", exc_info=True)


@app.route(route="negotiate", auth_level=func.AuthLevel.ANONYMOUS, methods=["POST"])
@app.generic_input_binding(arg_name="connection_info", type="signalRConnectionInfo",
                           hub_name="stratoflow", connection_string_setting="AzureSignalRConnectionString")
def negotiate(req: func.HttpRequest, connection_info: str) -> func.HttpResponse:
    """Hands the dashboard a SignalR connection for live batch stats."""
    return func.HttpResponse(connection_info, mimetype="application/json")
