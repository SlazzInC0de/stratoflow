<div align="center">

# ☁️ StratoFlow

### Fault-tolerant air-quality data pipeline on Azure

**A fleet of sensors streams through Event Hubs into a partitioned lake built not to lose a reading or count one twice, even when the network misbehaves and batches are retried.**

[![CI](https://github.com/SlazzInC0de/stratoflow/actions/workflows/deploy.yml/badge.svg)](https://github.com/SlazzInC0de/stratoflow/actions/workflows/deploy.yml)
![Python](https://img.shields.io/badge/Python-3.13-0f172a?logo=python&logoColor=3776AB)
![Azure Functions](https://img.shields.io/badge/Azure_Functions-0f172a?logo=azurefunctions&logoColor=0062AD)
![Terraform](https://img.shields.io/badge/Terraform-0f172a?logo=terraform&logoColor=844FBA)
![Synapse](https://img.shields.io/badge/Synapse_Serverless_SQL-0f172a?logo=microsoftazure&logoColor=0078D4)
![Tests](https://img.shields.io/badge/tests-81_passing-22c55e)
![Coverage](https://img.shields.io/badge/coverage-91%25-22c55e)
![Event Hubs](https://img.shields.io/badge/Event_Hubs-0f172a?logo=microsoftazure&logoColor=0078D4)
![License](https://img.shields.io/badge/License-MIT-22d3ee)

<br/>

[**▶ Open the live dashboard**](https://lemon-bush-06c1eae00.4.azurestaticapps.net) &nbsp;·&nbsp; [Live Azure results](#live-run-on-azure) &nbsp;·&nbsp; [Design decisions](#-design-decisions)

<br/>

<a href="https://lemon-bush-06c1eae00.4.azurestaticapps.net"><img src="docs/img/dashboard.jpg" alt="StratoFlow dashboard: air-quality sensors on a map of India with state borders, coloured on the CPCB PM2.5 bands, the pipeline stages with live counts, a ground-truth check and chaos controls" width="100%"/></a>

<sub>The console: sensors on a map of India with state borders (boundaries as recognised by India), packets flowing through the pipeline, a ground-truth check that shows its arithmetic, and one-click failure scenarios.</sub>

</div>

---

**Contents:** [Highlights](#-highlights) · [Streaming pipeline](#-streaming-pipeline) · [Dashboard](#️-dashboard) · [Emulator](#️-device-fleet-emulator) · [Architecture](#️-architecture) · [Validation and quarantine](#️-validation-and-quarantine) · [Storage: measured, not estimated](#-storage-measured-not-estimated) · [Analytics layer](#-analytics-layer) · [Tech stack](#-tech-stack) · [Run it locally](#-run-it-locally) · [Tests](#-tests) · [Design decisions](#-design-decisions) · [CI/CD](#-cicd) · [Cost](#-cost) · [Roadmap](#️-roadmap) · [Project structure](#-project-structure) · [Security and privacy](#-security-and-privacy) · [License](#-license)

---

## ✨ Highlights

| | |
|---|---|
| 🛰️ **Real data, real faults** | An emulator replays OpenAQ air-quality data from thousands of virtual sensors and injects duplicates, reordering, late packets, corrupt payloads and dropouts. |
| ☁️ **Proven live on Azure** | 20,000 readings through Event Hubs and a Consumption-plan Function: 19,639 of 19,639 valid readings landed, 0 duplicates, 363 of 363 bad packets dead-lettered, and no Event Hubs sequence number skipped. Three production-only bugs were found and fixed on the way. |
| 🎯 **No loss, no double counting** | On 14 days of real CPCB data replayed through chaos and forced batch retries, 851,374 of 851,374 valid readings landed, 0 duplicates, all 9,768 bad packets dead-lettered (including 1,126 real sensor faults), checked against the emulator's ground-truth manifest (local run; see the caveats under Design decisions). |
| ⏱️ **Late data handled** | An event-time watermark flags late readings and files them under the day they happened, not the day they arrived. |
| 🔎 **96% less data scanned** | Date and city partitioning cuts the bytes a dashboard query scans by 96.2% versus flat Parquet (99.9% versus CSV), on 861k real readings. |
| ♻️ **Replayable dead letters** | Bad packets are kept raw; after a fix, replay recovers what it can without re-landing anything. |
| 🗺️ **Live console** | A dashboard with the sensor fleet on a map of India, packets flowing through the pipeline, a ground-truth check, and failure scenarios to break it. |
| 🏗️ **100% IaC** | Storage, Event Hubs, dedup table, SignalR, Synapse and RBAC in Terraform. |
| ✅ **Tested + CI** | 81 pytest cases, 91% coverage, flake8 and `terraform validate` on every push. |

## 🏛️ Architecture

The original batch path, still running: CSV uploads validated row by row into Parquet. The streaming path is in [Streaming pipeline](#-streaming-pipeline).

```mermaid
flowchart LR
    U([📄 CSV upload]) --> R[(Blob Storage<br/>raw-uploads)]
    R -- blob trigger --> F{{Azure Function<br/>Python}}
    F --> V[Pandera-style<br/>row validation]
    V -- invalid rows + reason --> Q[(processed-output/<br/>quarantine/*.csv)]
    V -- valid rows --> P[(processed-output/<br/>*.parquet)]
    P --> S[[Synapse Serverless<br/>SQL Pool]]
    S --> A([📊 SQL analytics])

    subgraph IaC [Terraform managed]
        R
        Q
        P
        S
    end
```

## 🛡️ Validation and quarantine

Every row is checked independently, and failures are routed to quarantine with the reason attached, mirroring a production dead-letter pattern. Ranges are **sensor-type aware**: temperature, humidity, pressure and battery each have their own bounds.

Result on the bundled 500-row dataset with deliberately injected noise:

| Outcome | Rows |
|---|---:|
| ✅ Valid | **450** |
| Missing `reading_value` | 18 |
| Missing `device_id` | 15 |
| Out-of-range reading (sensor glitch) | 9 |
| Invalid dtype (`"ERROR"` string) | 8 |

## 📦 Storage: measured, not estimated

`python scripts/measure_storage.py` rewrites the 450 validated rows in every format and reports bytes on disk (pandas 3.0, pyarrow 26):

| Format | Bytes | vs CSV |
|---|---:|---:|
| CSV (LF line endings) | 28,043 | baseline |
| CSV (CRLF, as saved on Windows) | 28,494 | 1.6% larger |
| **Parquet, snappy (pipeline default)** | **10,910** | **61.1% smaller** |
| Parquet, zstd | 8,978 | 68.0% smaller |
| Parquet, gzip | 9,353 | 66.6% smaller |
| Parquet, uncompressed | 13,529 | 51.8% smaller |
| CSV + gzip -9 | 4,505 | 83.9% smaller |

**Reading the numbers honestly:** on a file this small, gzip on the raw CSV is smaller than any Parquet variant, because Parquet carries per-file schema and column metadata. Size is not why the pipeline uses Parquet. It is chosen because it is **typed and columnar**: Synapse reads only the columns a query needs, skips row groups using column statistics, and queries the file in place. A gzipped CSV has to be fully decompressed and parsed on every read. The gap in Parquet's favour grows with row count. CI re-runs this measurement on every push.

## 🔎 Analytics layer

```sql
SELECT sensor_type, AVG(reading_value) AS avg_reading, COUNT(*) AS readings
FROM OPENROWSET(
    BULK 'https://stratoflowdata.blob.core.windows.net/processed-output/valid_rows.parquet',
    FORMAT = 'PARQUET'
) AS rows
GROUP BY sensor_type;
```

More queries live in [`sql/analytics_queries.sql`](sql/analytics_queries.sql).

## 🌊 Streaming pipeline

```mermaid
flowchart LR
    E([🛰️ Emulator<br/>OpenAQ replay + chaos]) --> H[[Event Hubs]]
    H -- batch trigger --> F{{Azure Function<br/>stratoflow_stream}}
    F --> V[validate]
    V -- bad packet + reason --> D[(lake/dlq)]
    V --> X[dedup on device, seq<br/>Table Storage]
    X --> W[event-time watermark<br/>flag late / out of order]
    W --> P[(lake/readings<br/>date=/city=/*.parquet)]
    P --> C[compaction] --> S[[Synapse view<br/>partition pruning]]
    F -- batch stats --> R[[SignalR]] --> UI([📊 Dashboard])
```

Each Event Hubs batch goes through `pipeline/processor.py`:

1. **Validate** every packet; failures go to the dead-letter store, raw, with a reason code.
2. **Deduplicate** on `(device_id, seq)` against a Table Storage index. Each key remembers the batch that committed it, so a retried batch rewrites its own rows instead of treating them as duplicates.
3. **Watermark** on event time: readings behind the high-water mark minus the allowed lateness are flagged late but still landed, in their real day's partition.
4. **Write** Parquet partitioned by date and city with a deterministic file name per batch, so a retry overwrites instead of duplicating.
5. **Commit** dedup keys and the watermark only after the data is written.
6. **Trim** if another worker won the race: when Event Hubs moves a partition between instances, two batches can hold the same events. Whoever lost a key removes those rows from its own files.

### Results on real data

**Data:** 14 days (1 to 14 Nov 2025, Delhi's smog season) from 7 government reference monitors in the OpenAQ archive: Anand Vihar and the US Embassy (Delhi), Sector 62 (Noida), Lalbagh (Lucknow), Fort William (Kolkata), Bandra Kurla Complex (Mumbai) and Bapuji Nagar (Bengaluru). Each station drove 20 virtual sensors: **861,120 readings from 140 devices**, PM2.5 peaking above 500 µg/m³.

**Run:** emulator with 2% duplicates, 5% reordering, 2% late packets, 1% corrupt payloads and 0.1% dropouts, then `python -m pipeline.local --retry-rate 0.1`, which re-delivers 1 batch in 10 the way a crashed Function would:

| Check | Result |
|---|---:|
| Packets in (incl. 17,149 duplicates) | 878,269 |
| Valid unique readings landed / expected | **851,374 / 851,374** |
| Duplicate rows in the lake | **0** |
| Dead-lettered / expected | **9,768 / 9,768** |
| ...of which real sensor faults (negative PM2.5, 1,050 µg/m³ spikes, humidity over 100%) | 1,126 readings, 1,148 packets |
| Batches retried | 191 of 1,757 |
| Late readings flagged / out-of-order | 18,912 / 13,927 |
| Throughput (single process, Windows laptop) | ~9,300 packets/s |
| Files after compaction | 9,333 → 84 |
| Dead letters recovered by replay after a sensor-alias fix | 2,114 of 9,768 (the rest are truly corrupt) |

The 22-packet gap between duplicates sent (17,149) and duplicates dropped (17,127) is the retransmitted copies of faulty readings, which go to the dead-letter store instead; the manifest accounts for every one.

### Live run on Azure

Same pipeline deployed: emulator → Event Hubs (4 partitions) → Python Function on a Consumption plan → Table Storage dedup → Parquet on Blob. 20,000 real readings with 2% duplicates, 2% late packets and 1% corrupt payloads, checked by `pipeline.reconcile` against the emulator's manifest and by `scripts/check_deliveries.py` against per-delivery audit records:

| Check | Result |
|---|---:|
| Packets sent (incl. 377 duplicates) | 20,377 |
| Valid unique readings landed / expected | **19,639 / 19,639** |
| Duplicate rows in the lake | **0** |
| Dead-lettered / expected | **363 / 363** |
| Event Hubs sequence numbers never delivered to the Function | **0** (255 deliveries, 4 partitions) |

<p align="center"><img src="docs/img/live-runs.png" alt="Bar chart of three live runs. Run 1: 16,248 landed, 3,391 lost. Run 2: 19,639 landed plus 147 landed twice. Run 3: 19,639 of 19,639 with 0 duplicates and 363 of 363 dead letters." width="100%"/></p>

Getting there took three live runs that unit tests could not have caught; each is now a regression test:

1. **3,500 events silently lost.** The trigger had no `dataType`, so the Functions host parsed every body as JSON before our code ran. One corrupt packet failed the whole batch of 100, all retries failed the same way, and Event Hubs moved on. Found by auditing every delivery's partition and sequence range: 35 holes of exactly 100, matching "failed after 5 retries" in App Insights and zero `invalid_json` rows in the dead-letter store. Fix: receive raw bytes.
2. **147 rows landed twice.** When Event Hubs moved a partition between instances, both processed overlapping events with different batch boundaries, and both passed dedup before either committed. Fix: after the insert-only commit, a batch removes from its own files the rows another batch owns.
3. **Logs that never arrived.** The Azure SDK logged every HTTP call at INFO (~150 per batch) and filled the Application Insights daily cap, hiding the errors above. Fix: SDK logs at WARNING.

**Partitioning benchmark** (`scripts/benchmark_partitioning.py --data "data/openaq/*.csv" --replicas 20 --city Delhi`; query: hourly PM2.5 for Delhi on 7 Nov 2025; bytes from Parquet column-chunk metadata, which is what Synapse Serverless bills on; all three layouts return identical answers):

<p align="center"><img src="docs/img/partitioning.png" alt="Bytes scanned by one query on a log scale: CSV 111.2 MB, flat Parquet 1.92 MB, partitioned Parquet 73.1 KB" width="100%"/></p>

| Layout | Bytes scanned | vs CSV |
|---|---:|---:|
| CSV | 111.2 MB | baseline |
| Flat Parquet | 1.92 MB | 98.3% less |
| **Partitioned Parquet** | **73.1 KB** | **99.9% less, 96.2% less than flat Parquet** |

Partitioned scans stay the size of one partition as the lake grows; flat scans grow with it. At this size both Parquet layouts sit under Synapse's 10 MB per-query minimum, so the saving shows up in cost once the lake is larger. On a local engine the query is equally fast either way (10 to 16 ms in DuckDB); the point is bytes billed, not latency.

Tools: `pipeline.reconcile` (lake vs manifest), `pipeline.compact`, `pipeline.replay_dlq --map-sensor pm2.5_raw=pm25`. Synapse views are in [`sql/streaming_views.sql`](sql/streaming_views.sql). A synthetic run (1,000 devices, 192,000 readings) reproduces without downloading anything; see the emulator section.

## 🗺️ Dashboard

**[▶ lemon-bush-06c1eae00.4.azurestaticapps.net](https://lemon-bush-06c1eae00.4.azurestaticapps.net)** (Azure Static Web Apps)

`dashboard/` is a Vite console: the fleet on a fixed SVG map of India (boundaries as recognised by India, state lines from Natural Earth) coloured on the CPCB PM2.5 bands, packets flowing to the lake or dead letters, a ground-truth ledger that shows landed + in flight = sent with a Balanced / Mismatch badge, an incident feed, and sliders plus one-click scenarios (duplicate storm, late and reordered, network dropouts, corrupt payloads) to inject chaos. Hover a sensor for its reading; click it for a Three.js model of that monitor and its recent readings. Demo mode simulates the fleet and pipeline in the browser; live mode reads batch stats from the Function over SignalR, shows a dash instead of 0 until the first batch arrives, and shows the recorded live run while Azure is paused. See [`dashboard/README.md`](dashboard/README.md).

<p align="center"><img src="docs/img/dashboard-sensor.jpg" alt="A sensor panel open over the map: a 3D model of the monitor in Kolkata, its current PM2.5 reading of 73.1 µg/m³ marked moderate, and a hover card on a Delhi sensor" width="80%"/></p>

**Try it**

1. **Demo fleet** runs entirely in the browser: 600 simulated sensors, the full pipeline and its ground-truth check.
2. Raise a slider or press **Inject a chaos burst**. Duplicates are dropped, corrupt packets go to dead letters, and the check stays balanced.
3. Pick a sensor or click a pillar to open the monitor and its readings.
4. **Live Azure** connects over SignalR to the deployed Function and shows real batch counts while the emulator streams. It needs the Azure resources running.

## 🛰️ Device-fleet emulator

`emulator/` turns real air-quality data into a live stream from a fleet of virtual sensors, then breaks it the way real IoT networks do. It is the load generator and chaos harness for the streaming pipeline.

- **Real data replay**: reads the [OpenAQ](https://openaq.org) public archive (`scripts/fetch_openaq.py`, no API key). Each station can drive many virtual devices (`--replicas`) with small seeded noise, so a few real stations scale to thousands of devices. A synthetic fallback with a diurnal PM2.5 cycle is built in.
- **Fault injection**: duplicates (retransmits), out-of-order and late packets, four kinds of malformed payload, and devices that go offline and flush their backlog in a burst on reconnect.
- **Ground-truth manifest**: every injected fault is counted, including `expected_valid_unique`, the exact number of rows a correct pipeline must land. Pipeline correctness is checked against it, not eyeballed. Faults already present in real data (negative PM2.5, humidity above 100%) are judged by the pipeline's own rules and counted separately as `source_faults`.
- **Load control**: `--rate` caps packets per second; uncapped it generates ~78k packets/s on a 2-core machine.
- **Sinks**: stdout, JSONL file or Azure Event Hubs (`pip install -r requirements-emulator.txt`).

```bash
# Real data: fetch two weeks for some stations (ids from explore.openaq.org)
python scripts/fetch_openaq.py --station <ID>:Delhi --station <ID>:Bengaluru --start 2025-11-01 --days 14

# 50 virtual devices per station, chaos on, 500 packets/s into Event Hubs
python -m emulator --source replay --data "data/openaq/*.csv" --replicas 50 \
    --chaos dup=0.02,reorder=0.05,late=0.02,malformed=0.01,dropout=0.001 \
    --rate 500 --sink eventhub --manifest out/manifest.json

# Offline: synthetic fleet to a file
python -m emulator --source synthetic --devices 1000 --chaos dup=0.02,late=0.02 --sink jsonl:out/stream.jsonl
```

Sample manifest (1,000 synthetic devices, 24 h, chaos as above):

| Metric | Value |
|---|---:|
| Source readings | 192,000 |
| Packets sent | 195,771 |
| Duplicates | 3,771 |
| Reordered / late | 9,774 / 3,943 |
| Malformed | 1,938 |
| Offline episodes / backlog readings | 83 / 1,567 |
| **Expected valid unique rows** | **190,062** |

## 🧰 Tech stack

| Layer | Tool |
|---|---|
| Storage | Azure Blob Storage |
| Compute | Azure Functions (Python, blob trigger) |
| Validation | pandas + Pandera schema |
| Format | Parquet (PyArrow) |
| Analytics | Azure Synapse Serverless SQL |
| IaC | Terraform (`azurerm`) |
| CI | GitHub Actions |
| Tests | Pytest |

## 🚀 Run it locally

```bash
git clone https://github.com/SlazzInC0de/stratoflow.git
cd stratoflow
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt pytest pytest-cov

# Phase 1 pipeline on the sample data
python scripts/generate_sample_data.py     # optional: regenerate raw data
python scripts/split_valid_invalid.py      # -> data/valid_rows.csv + data/quarantined_rows.csv
python scripts/convert_to_parquet.py       # -> data/valid_rows.parquet (+ size report)
python scripts/measure_storage.py          # CSV vs Parquet vs gzip comparison

pytest -v --cov=function_app --cov=schemas --cov=scripts.split_valid_invalid
```

**Deploy the infrastructure**

```bash
az provider register --namespace Microsoft.EventHub
az provider register --namespace Microsoft.SignalRService
cd terraform
terraform init
terraform plan -out tfplan
terraform apply tfplan
cd ..
func azure functionapp publish "$(terraform -chdir=terraform output -raw function_app_name)"
```

Terraform creates the Function App (Linux, Consumption plan, Python 3.11) with every setting wired in: Event Hubs connection, SignalR, the lake container, the dedup table and CORS for the dashboard origins. Nothing is configured by hand.

**Host the dashboard** (Azure Static Web Apps, Free; Terraform already added its URL to the Function and SignalR CORS lists)

```bash
cd dashboard && npm ci
VITE_FUNCTION_URL="$(terraform -chdir=../terraform output -raw function_app_url)" npm run build
npx @azure/static-web-apps-cli deploy ./dist --env production \
    --deployment-token "$(terraform -chdir=../terraform output -raw dashboard_deploy_token)"
terraform -chdir=../terraform output -raw dashboard_url
```

Open it, choose **Live Azure**, press **Connect**, then start the emulator.

**Live load test**

```bash
export EVENTHUB_CONNECTION_STRING="$(terraform -chdir=terraform output -raw emulator_connection_string)"
export EVENTHUB_NAME=readings
python -m emulator --source replay --data "data/openaq/*.csv" --replicas 10 \
    --chaos dup=0.02,late=0.02,malformed=0.01 --rate 200 --max-readings 20000 \
    --sink eventhub --manifest out/manifest-azure.json
az storage blob download-batch -d out/azure-lake -s lake --account-name stratoflowdata --auth-mode login
python -m pipeline.reconcile --lake out/azure-lake --manifest out/manifest-azure.json
```

Event Hubs bills by the hour even when idle. To stop it after a test run, `terraform destroy -target azurerm_eventhub_namespace.main` (Terraform also removes the Function App, whose settings depend on it; check the plan it prints), then `terraform apply` and `func azure functionapp publish` to bring both back.

## 🧪 Tests

72 pytest cases, **92% line coverage** across the batch pipeline, emulator, streaming processor and Functions. The batch path keeps **96%** (`function_app.py`, `schemas/`, `scripts/split_valid_invalid.py`; the 3 uncovered lines are the script's `__main__` block).

| Suite | Covers |
|---|---|
| `test_schema.py` | Per-sensor range checks, nulls, invalid categories |
| `test_split.py` | Row routing and reason codes for each failure type |
| `test_emulator.py` | Emulator: lossless clean stream, every injected fault reconciled against the manifest, event-order breaks, dropout bursts, determinism, OpenAQ replay, CLI end to end |
| `test_pipeline.py` | Streaming processor: every validation reason code, dedup within and across batches, idempotent retries, late and out-of-order flags, late rows in their own day partition, end-to-end chaos run reconciled against the manifest, compaction, DLQ replay, Event Hubs and SignalR handlers, Table Storage store |
| `test_function_app.py` | The real blob-trigger handler with Azure Storage mocked: Parquet + quarantine outputs, nested blob paths, clean batches with no quarantine file, and storage outages surfacing as errors |

## 🧭 Design decisions

| Decision | Why | Trade-off / alternative |
|---|---|---|
| **Quarantine bad rows** instead of failing the batch | One bad sensor reading should not block 449 good ones; every rejected row keeps its reason code | Bad rows need a follow-up process; a dead-letter queue with alerts is on the roadmap |
| **Validation rules per sensor type** | Temperature and pressure have very different valid ranges | New sensor types need a code change (no schema evolution yet) |
| **Re-raise on storage errors** | The Functions runtime retries failed blob triggers, so transient outages heal themselves | A persistently broken file retries until the poison-blob limit |
| **Overwrite outputs** (`overwrite=True`) | Re-processing the same upload is idempotent | Two different uploads with the same file name overwrite each other |
| **Parquet + Synapse Serverless** | Columnar, queryable in place, billed per TB scanned | Not a real-time store; queries take seconds, not milliseconds |
| **Dedup key `(device_id, seq)` owned by a batch, per-batch context** | Retries are the normal failure mode of Event Hubs triggers; a batch keeps its own keys and the state it started from, so a retry rewrites identical rows rather than dropping or re-flagging them. Watermark and device maxima only move forward (ETag-guarded), so concurrent partitions cannot drag them back | A crash between writing files and committing keys, followed by a redelivery with *different* batch boundaries, could land a row twice; `dbo.readings_dedup_audit` and `pipeline.reconcile` catch it |
| **Retry, then park** | An Event Hubs trigger does not redeliver a batch whose function failed; its checkpoint moves on. The first live run lost 30 of ~230 batches that way with no visible error. Now each batch is retried 5 times with exponential backoff (safe because processing is idempotent), and a batch that still fails is written raw to `failed_batches/` for `pipeline.replay_dlq` | A poison batch costs about a minute of retries before it is parked |
| **Claim, then trim** | A partition moving between instances makes two workers process the same events concurrently. After committing its keys, a batch re-reads who owns them and rewrites its own per-batch files without the rows it lost; dead letters are claimed by Event Hubs partition and sequence number | Costs one extra dedup read per batch, and a second write only when a race actually happened |
| **Raw bytes from Event Hubs, audit every delivery** | The host's JSON conversion threw on one corrupt packet and dropped its whole batch before our code ran. Each delivery now writes its partition and sequence range to `audit/`, so `scripts/check_deliveries.py` can prove nothing was skipped | One tiny blob per delivery |
| **Lateness per device, not one global watermark** | Event Hubs partitions are consumed at different speeds; with a global watermark a fast partition made 59% of readings in slower ones look late | Cross-device skew is not flagged, only a device's own delayed readings |
| **Land late data, flag it** | A reading from a sensor that was offline for an hour is still a true reading | Partitions are never truly closed; compaction folds in late files on its next run |
| **One small file per batch, then compaction** | Small deterministic files make retries safe | Query engines hate small files, so `pipeline.compact` merges partitions once they are older than Event Hubs retention (no redelivery possible), writing the merged file before deleting parts. It runs on a local copy of the lake for now |
| **Terraform with imported resources** | Resources first created by CLI are now version-controlled and reproducible | `apply` stays manual because the institutional tenant blocks service principals |

## 🔁 CI/CD

GitHub Actions runs on every push and PR:

- **Test & Lint**: Pytest with coverage, the storage measurement and flake8, with results published to each run's summary
- **Terraform Validate & Format**: `fmt -check` and `validate` without cloud credentials

`terraform apply` is run manually. The institutional Azure tenant blocks service principal creation, which GitHub Actions normally needs to authenticate. In an unrestricted tenant this would move to OIDC federated credentials.

## 💸 Cost

Consumption-tier Functions (1M free executions/month), Blob Storage and pay-per-query Synapse keep **1,000 runs/month under $1**.

## 🗺️ Roadmap

- [x] Device-fleet emulator with fault injection and ground-truth manifest
- [x] Event Hubs ingestion with dedup and late-data handling
- [x] Partition Parquet by date and city, with compaction
- [x] Dead-letter store with replay
- [x] Dashboard with live batch stats, hosted on Azure Static Web Apps
- [x] Live end-to-end run on Azure reconciled against ground truth, with per-delivery audits
- [ ] Schema evolution for new sensor types
- [ ] OIDC-based `terraform apply` in CI

## 📁 Project structure

```text
stratoflow/
├── function_app.py        # Azure Functions: CSV blob trigger, Event Hubs stream, SignalR negotiate
├── schemas/               # Validation schema and sensor ranges
├── emulator/              # Device-fleet emulator: replay, chaos, sinks
├── pipeline/              # Streaming processor, reconcile, compact, DLQ replay
├── dashboard/             # live console (Vite, SVG map, Three.js sensor model)
├── scripts/               # OpenAQ fetch, benchmark, delivery audit check, CSV tools
├── tests/                 # Pytest suite
├── sql/                   # Synapse analytics queries
├── terraform/             # IaC: storage, Event Hubs, Function, SignalR, Static Web App, Synapse, IAM
├── data/                  # Sample dataset and outputs
├── docs/img/              # README screenshots and charts
└── .github/workflows/     # CI pipeline
```

## 🔒 Security and privacy

- Storage containers are private and access is granted through Terraform-managed RBAC.
- Azure credentials live in GitHub Actions secrets, never in the repo.
- The bundled data is synthetic sensor data, not real user data. OpenAQ data is public and contains no personal data.
- The emulator's Event Hubs key can only send; the Function's can only listen.
- Found a vulnerability? Please report it privately as described in [SECURITY.md](SECURITY.md).

## 📄 License

MIT © [Suryansh Verma](https://github.com/SlazzInC0de)
