# Event-Driven Data Quality Framework

**Validate every file the moment it lands — with the right engine for its size, and contracts your data owners can edit in YAML.**

An S3 upload (or a "file landed" message) produces an **EventBridge** or **SNS** event → an **AWS Lambda** validates the file against a **per-source YAML contract** (schema + data quality rules) → the file is routed to `validated/` or `quarantine/`, a JSON report is written, and the outcome is published to **SNS**.

The engine is picked by **file size**:

| File size | Engine chain (tried in order) | Why |
|---|---|---|
| ≤ 100 MB (configurable) | **DuckDB** → pandas | In-process, columnar, millisecond start-up, no JVM |
| > 100 MB | **PySpark** (local mode) → pandas | Parallel, out-of-core, handles files DuckDB-in-Lambda would struggle with |
| Any engine fails to start / load / run | next engine in the chain; **pandas** is the last resort | Lowest-dependency engine keeps validation running |

```text
46 tests · DuckDB / PySpark / pandas parity-tested on the same contracts · S3 + SNS flow tested with moto · SAM template lint-clean
```

---

## Table of contents
1. [Architecture](#1-architecture)
2. [How one file flows through the system](#2-how-one-file-flows-through-the-system)
3. [Repository layout](#3-repository-layout)
4. [Run it locally — step by step](#4-run-it-locally--step-by-step)
5. [Demo scenarios](#5-demo-scenarios)
6. [Writing a data contract (YAML reference)](#6-writing-a-data-contract-yaml-reference)
7. [Reports and SNS messages](#7-reports-and-sns-messages)
8. [Deploy to AWS](#8-deploy-to-aws)
9. [Extending the framework](#9-extending-the-framework)
10. [Design decisions](#10-design-decisions)
11. [Configuration reference](#11-configuration-reference)

---

## 1. Architecture

```mermaid
flowchart LR
    subgraph Producers
        P1[Upstream system<br/>uploads file]
        P2[Batch job<br/>publishes message]
    end

    P1 -->|PutObject| S3L[(S3 landing/)]
    S3L -->|Object Created| EB{{EventBridge<br/>rule: prefix landing/}}
    P2 -->|file landed msg| SNSIN{{SNS<br/>file-arrivals}}

    EB --> L[Lambda<br/>dq_framework.handler]
    SNSIN --> L

    L -->|1. read contract| CFG[(YAML contracts<br/>per source)]
    L -->|2. size ≤ 100 MB| D[DuckDB]
    L -->|2. size > 100 MB| SP[PySpark local]
    D -. fails .-> PD[pandas fallback]
    SP -. fails .-> PD

    L -->|PASSED| V[(S3 validated/)]
    L -->|FAILED| Q[(S3 quarantine/)]
    L -->|always| R[(S3 dq-reports/)]
    L -->|status attribute| SNSOUT{{SNS dq-results}}
    SNSOUT -->|filter: PASSED| DS[Downstream loader]
    SNSOUT -->|filter: FAILED, ERROR| AL[Alerts / on-call]
    L -. infra failure .-> DLQ[(SQS DLQ)]
```

## 2. How one file flows through the system

```mermaid
sequenceDiagram
    autonumber
    participant EV as EventBridge / SNS / SQS
    participant H as handler.lambda_handler
    participant E as events.parse_event
    participant C as ConfigRegistry
    participant R as router
    participant EN as Engine (DuckDB/Spark/pandas)
    participant S as Storage (S3 or local)
    participant N as Notifier (SNS)

    EV->>H: event (any of 6 shapes)
    H->>E: normalize
    E-->>H: [FileRef(bucket, key, size?)]
    H->>C: resolve(FileRef) by key glob or source_name
    C-->>H: SourceConfig (schema + rules)
    H->>S: size from event, else HeadObject
    H->>R: select_engine_chain(size)
    H->>S: download to /tmp
    loop each engine in chain until one succeeds
        R->>EN: load file (all columns as STRING)
        R->>EN: schema checks + quality rules
    end
    H->>S: copy to validated/ or quarantine/
    H->>S: write JSON report
    H->>N: publish result (status, source attributes)
```

**The decision tree in plain words**

```mermaid
flowchart TD
    A[Event arrives] --> B{Contract found<br/>for this key?}
    B -- no --> X[ERROR report<br/>file left in landing/]
    B -- yes --> C{Size known<br/>from event?}
    C -- no --> C2[S3 HeadObject] --> D
    C -- yes --> D{size > threshold?}
    D -- no --> E[chain = duckdb, pandas]
    D -- yes --> F[chain = spark, pandas]
    E --> G[Try next engine]
    F --> G
    G --> H{Engine loaded and<br/>validated file?}
    H -- no, more engines --> G
    H -- no engines left --> X
    H -- yes --> I{Any error-severity<br/>check failed?}
    I -- yes --> Q[FAILED → quarantine/]
    I -- no --> W{Any warnings?}
    W -- yes --> PW[PASSED_WITH_WARNINGS → validated/]
    W -- no --> P[PASSED → validated/]
```

## 3. Repository layout

```text
event-driven-dq-framework/
├── src/dq_framework/
│   ├── handler.py          # Lambda entry point (warm-start cached pipeline)
│   ├── events.py           # EventBridge / SNS / SQS / S3 / direct event normalizer
│   ├── config.py           # YAML contract parsing + key → source resolution
│   ├── router.py           # size-based engine selection + fallback loop
│   ├── pipeline.py         # resolve → validate → route → report → notify
│   ├── engines/
│   │   ├── base.py         # the Engine contract (validation primitives)
│   │   ├── sql_engine.py   # shared SQL implementation for DuckDB + Spark
│   │   ├── duckdb_engine.py
│   │   ├── spark_engine.py
│   │   └── pandas_engine.py
│   ├── validators/
│   │   ├── schema.py       # required/unexpected columns, types, nullability
│   │   └── quality.py      # rule registry: unique, regex, range, accepted_values...
│   ├── storage.py          # S3Storage / LocalStorage (bucket → folder)
│   ├── notifier.py         # SNS publisher / local outbox
│   ├── models.py           # FileRef, CheckResult, ValidationReport
│   └── cli.py              # local runner: feed any event JSON to the real handler
├── config/sources/         # ONE YAML PER SOURCE: customers, orders, transactions
├── events/                 # sample EventBridge, SNS, SQS and direct events
├── scripts/generate_test_data.py
├── tests/                  # 46 tests incl. engine parity and moto S3/SNS
├── infra/template.yaml     # AWS SAM: bucket, EventBridge rule, SNS, Lambda, DLQ
├── Dockerfile              # Lambda container image with Java 17 for Spark
├── docs/DESIGN.md          # trade-offs and Q&A for defending the design
└── Makefile
```

## 4. Run it locally — step by step

Everything runs on a laptop. "S3 buckets" become folders under `local_s3/`, and SNS messages are written to `local_s3/_sns_outbox/` so you can see exactly what would be published.

### Step 1 — Prerequisites
| Tool | Version | Why |
|---|---|---|
| Python | 3.10 – 3.13 | the framework |
| Java | 17 or 21 | only for the PySpark path (`java -version` to check) |
| make | any | optional shortcut runner |

> No Java? Everything still works — Spark fails to start, the framework records that and **falls back to pandas**, which is itself a nice demonstration.

### Step 2 — Create a virtual environment and install
```bash
git clone https://github.com/<you>/event-driven-dq-framework.git
cd event-driven-dq-framework
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -U pip
pip install -e ".[dev]"
```
*Why a venv:* some Linux distributions patch the system `setuptools` in a way that breaks the PySpark build; a venv avoids that and keeps the project isolated.

### Step 3 — Generate test files and matching events
```bash
python scripts/generate_test_data.py
```
This creates realistic files in `local_s3/dq-landing-bucket/landing/…` — one clean and one deliberately broken file per source, a Parquet file, and a 5 MB "large" file — plus events in `events/` whose `size` fields match the real file sizes.

| File | What's wrong with it (on purpose) |
|---|---|
| `customers_20261021.csv` | nothing |
| `customers_bad_20261021.csv` | 3 duplicate IDs, 40 bad emails (4%), country `XX`, age `150`/`abc`, date `2026-13-45`, a future date, boolean `maybe`, a blank first name |
| `orders_20261021_1200.csv` | nothing |
| `orders_bad_20261021_1300.csv` | extra `promo_code` column, 11 totals that don't add up, status `LOST`, quantity `-2`, 5 `EUR` rows |
| `transactions_20261021.parquet` | nothing |
| `orders_large_5mb.csv` | nothing — used for the Spark path |

### Step 4 — Run the tests
```bash
pytest -q                 # all 46; Spark tests auto-skip without Java
pytest -q -m "not spark"  # quick run without starting a JVM
```

### Step 5 — Send your first event through the real Lambda handler
```bash
python -m dq_framework.cli --event events/eventbridge_customers_valid.json
```
Expected:
```text
 File    : s3://dq-landing-bucket/landing/customers/customers_20261021.csv  (73,478 bytes)
 Source  : customers    Trigger: eventbridge
 Engine  : chain=['duckdb', 'pandas']  used=duckdb
           - duckdb     209 ms  ok
 Rows    : 1000
 STATUS  : PASSED
 [PASS] schema  schema_required_columns   all 9 expected columns present
 ...
 Routed to : s3://dq-landing-bucket/validated/customers/2026/10/21/customers_20261021.csv
```

### Step 6 — Send a broken file and watch it get quarantined
```bash
python -m dq_framework.cli --event events/eventbridge_customers_bad.json
```
```text
 STATUS  : FAILED
 [FAIL] schema  schema_type_age          1 value(s) are not valid integer
 [FAIL] quality customer_id_unique       3 duplicate row(s) on ['customer_id']
 [WARN] quality email_format             40 value(s) ... (4.0%, allowed <= 2.0%)
 [FAIL] quality country_iso_allowed      5 value(s) in 'country' outside [...]
 ...
 Routed to : s3://dq-landing-bucket/quarantine/customers/2026/10/21/customers_bad_20261021.csv
```
Note the **WARN** row: `email_format` is `severity: warn` with a 2% tolerance, so on its own it would not block the file.

### Step 7 — Same thing, delivered via SNS
```bash
python -m dq_framework.cli --event events/sns_orders_bad.json
```
`events/sns_orders_bad.json` is an SNS envelope whose `Message` is an S3 notification — exactly what Lambda receives from an S3 → SNS → Lambda subscription. The report shows `Trigger: sns>s3`.

### Step 8 — Exercise the large-file (PySpark) path
```bash
# Lower the threshold to 1 MB so the 5 MB sample counts as "large"
python -m dq_framework.cli --event events/eventbridge_orders_large.json --threshold-mb 1

# Or create a real 120 MB file and use the real 100 MB threshold
python scripts/generate_test_data.py --large-mb 120
python -m dq_framework.cli --event events/eventbridge_orders_large.json
```
Expected: `chain=['spark', 'pandas']  used=spark`. The first run includes JVM start-up (~10–20 s locally) — see [Design decisions](#10-design-decisions) for why the session is cached across warm invocations.

### Step 9 — Prove the fallback works
```bash
DQ_SIMULATE_ENGINE_FAILURE=spark python -m dq_framework.cli \
    --event events/eventbridge_orders_large.json --threshold-mb 1
```
```text
 Engine  : chain=['spark', 'pandas']  used=pandas
           - spark        0 ms  FAILED -> EngineUnavailable: simulated failure of 'spark'
           - pandas    1045 ms  ok
 [SKIP] quality total_matches_line_items   sql_expression rules need a SQL engine
```
`DQ_SIMULATE_ENGINE_FAILURE` is a failure-injection switch for demos and tests. Every attempt is recorded in the report.

### Step 10 — Inspect the outputs
```bash
find local_s3 -path '*validated*' -o -path '*quarantine*' -o -path '*dq-reports*' | sort
cat local_s3/_sns_outbox/*.json | head -40      # what SNS subscribers would receive
```

### Optional — Run inside the real Lambda runtime with Docker
The image includes the Lambda Runtime Interface Emulator:
```bash
docker build -t dq-framework .
docker run --rm -p 9000:8080 \
  -e DQ_STORAGE_MODE=local -e DQ_LOCAL_ROOT=/data \
  -v "$PWD/local_s3:/data" dq-framework
# in another terminal
curl -s -XPOST localhost:9000/2015-03-31/functions/function/invocations \
     -d @events/eventbridge_customers_valid.json | python -m json.tool
```

## 5. Demo scenarios

| Command | Event shape | Expected |
|---|---|---|
| `make run-valid` | EventBridge S3 Object Created | `PASSED`, DuckDB |
| `make run-bad` | EventBridge S3 Object Created | `FAILED`, quarantined |
| `make run-sns` | SNS → S3 notification | `FAILED` (schema drift + rules) |
| `make run-sns-valid` | SNS custom message with `source_name` | `PASSED` |
| `make run-parquet` | EventBridge custom event | `PASSED`, routed to `curated/payments/...` |
| `make run-batch` | SQS batch with 2 files | both `PASSED` |
| `make run-large` | EventBridge, 5 MB file, 1 MB threshold | `PASSED`, **PySpark** |
| `make run-fallback` | as above, Spark "down" | `PASSED`, **pandas** fallback |
| `make run-unknown` | key with no contract | `ERROR`, file left in place |
| `make demo` | all of the above | |

## 6. Writing a data contract (YAML reference)

Adding a new feed = adding one file to `config/sources/`. No code change, no redeploy if contracts are loaded from S3 (`DQ_CONFIG_LOCATION=s3://bucket/contracts/`).

```yaml
source: orders                      # unique name; used in report paths and SNS attributes
description: Hourly order feed
owner: commerce-data-team@example.com
engine: duckdb                      # optional: force an engine for this source

match:
  patterns: ["landing/orders/*.csv"]  # glob(s) against the S3 key

file:
  format: csv                       # csv | parquet | json (newline-delimited)
  delimiter: ","
  header: true

schema:
  allow_extra_columns: false        # detect schema drift
  extra_columns_severity: error     # error = block, warn = report only
  columns:
    - { name: order_id,  type: integer,   nullable: false }
    - { name: order_ts,  type: timestamp, nullable: false }
    - { name: amount,    type: double }

quality_rules:
  - name: order_id_unique
    type: unique
    columns: [order_id]
  - name: amount_sane
    type: range
    column: amount
    min: 0
    max: 100000
    severity: warn                  # error (default) | warn
    max_failure_pct: 0.5            # or max_failures: 10   (default: zero tolerance)

outputs:                            # optional per-source routing
  valid_prefix: curated/commerce/orders
  quarantine_prefix: quarantine/commerce/orders
```

**Column types:** `string`, `integer`, `double` (`float`/`decimal`/`number`), `boolean`, `date` (ISO `YYYY-MM-DD`), `timestamp` (ISO 8601).

**Rule types**

| `type` | Parameters | Fails on | Engines |
|---|---|---|---|
| `not_null` | `column` | NULL / empty values | all |
| `unique` | `columns` (or `column`) | rows beyond the first per key | all |
| `accepted_values` | `column`, `values` | values outside the list | all |
| `range` | `column`, `min` and/or `max` | out-of-range or non-numeric | all |
| `regex` | `column`, `pattern` | non-matching values | all |
| `length` | `column`, `min` and/or `max` | string length outside bounds | all |
| `row_count` | `min` and/or `max` | file row count outside bounds | all |
| `sql_expression` | `expression` (SQL boolean) | rows where it is false/NULL | DuckDB, Spark (skipped on pandas) |

NULLs are ignored by every rule except `not_null`/`nullable: false` — nullability is its own decision.

## 7. Reports and SNS messages

Every run writes `dq-reports/<source>/<date>/<file>_<run_id>.json`:
```json
{
  "run_id": "20261021T120002-7eeccf02",
  "status": "FAILED",
  "source": "customers",
  "file": { "uri": "s3://dq-landing-bucket/landing/customers/customers_bad_20261021.csv", "size_bytes": 73558 },
  "trigger": "eventbridge",
  "engine": {
    "size_threshold_bytes": 104857600,
    "chain": ["duckdb", "pandas"],
    "used": "duckdb",
    "attempts": [{ "engine": "duckdb", "succeeded": true, "duration_ms": 161, "error": null }]
  },
  "row_count": 1000,
  "summary": { "passed": 9, "failed": 8, "warning": 1, "skipped": 0, "error": 0, "total": 18 },
  "checks": [
    { "name": "customer_id_unique", "category": "quality", "rule_type": "unique", "status": "failed",
      "severity": "error", "column": "customer_id", "failed_count": 3, "total_count": 1000,
      "failure_pct": 0.3, "threshold": "0", "message": "3 duplicate row(s) on ['customer_id']" }
  ],
  "routed_to": "s3://dq-landing-bucket/quarantine/customers/2026/10/21/customers_bad_20261021.csv"
}
```

The SNS message is a compact summary with **message attributes** `status` and `source`, so subscribers use [filter policies](https://docs.aws.amazon.com/sns/latest/dg/sns-message-filtering.html) instead of parsing:
```json
{ "status": ["FAILED", "ERROR"] }          // alerting subscription
{ "status": ["PASSED", "PASSED_WITH_WARNINGS"], "source": ["orders"] }   // orders loader
```

## 8. Deploy to AWS

> The SAM template passes `cfn-lint` and the S3/SNS code paths are tested against moto, but treat the first deployment as a dev-account exercise: build the image and run the smoke test below before anything else.

```bash
# 1. Build the container image and deploy (AWS SAM CLI + Docker)
sam build  -t infra/template.yaml
sam deploy --guided            # stack name e.g. dq-framework; accept the defaults

# 2. Read the outputs
aws cloudformation describe-stacks --stack-name dq-framework \
  --query "Stacks[0].Outputs" --output table

BUCKET=<LandingBucketName>; ARRIVALS=<FileArrivalTopicArn>

# 3. Path A - S3 upload -> EventBridge -> Lambda
aws s3 cp local_s3/dq-landing-bucket/landing/customers/customers_bad_20261021.csv \
          s3://$BUCKET/landing/customers/customers_bad_20261021.csv

# 4. Path B - publish a "file landed" message to SNS
aws s3 cp local_s3/dq-landing-bucket/landing/orders/orders_20261021_1200.csv \
          s3://$BUCKET/staging/orders_20261021_1200.csv
aws sns publish --topic-arn $ARRIVALS \
  --message "{\"bucket\":\"$BUCKET\",\"key\":\"staging/orders_20261021_1200.csv\",\"source_name\":\"orders\"}"

# 5. Look at the results
aws s3 ls s3://$BUCKET/ --recursive | grep -E "validated|quarantine|dq-reports"
sam logs -n DqFunction --stack-name dq-framework --tail
```

What the template creates: an encrypted landing bucket with EventBridge notifications on, an EventBridge rule scoped to the `landing/` prefix (so the function's own writes never re-trigger it), a file-arrival SNS topic, a results SNS topic (optional email alert filtered to `FAILED`/`ERROR`), the Lambda (container image, 4 GB memory, 10 GB `/tmp`, 15 min timeout), and an SQS dead-letter queue.

## 9. Extending the framework

**A custom rule** — one decorated function; YAML can use it immediately:
```python
from dq_framework.validators.quality import rule

@rule("no_test_accounts")
def _no_test_accounts(engine, spec, rows):
    bad = engine.regex_mismatch_count(spec.get("column"), r"^(?!TEST).*")
    return bad, rows, f"{bad} test account(s) found"
```

**A new engine** (Polars, Athena, Snowflake…) — implement `engines.base.Engine` and register it:
```python
from dq_framework.engines import register_engine
register_engine("polars", lambda settings: PolarsEngine())
# then: DQ_SMALL_FILE_ENGINES=polars,duckdb,pandas
```

**Contracts from S3** — set `DQ_CONFIG_LOCATION=s3://my-config-bucket/contracts/`; data owners update YAML through a PR → CI uploads it → no Lambda redeploy.

## 10. Design decisions

The short version; [`docs/DESIGN.md`](docs/DESIGN.md) has the full trade-off discussion and likely review questions.

| Decision | Reasoning |
|---|---|
| **Size from metadata, not from an engine** | EventBridge events carry `object.size`; otherwise one `HeadObject`. Opening the file just to measure it would cost what we're trying to avoid. |
| **DuckDB for ≤ 100 MB** | No JVM, ~200 ms end-to-end, columnar, spills to `/tmp` instead of crashing. |
| **PySpark for > 100 MB** | Parallel and out-of-core; runs in local mode inside the Lambda container. The session is cached so warm invocations skip JVM start-up. |
| **pandas as last resort** | Fewest moving parts. If it also fails, the run is `ERROR` — never a silent pass. |
| **All CSV columns loaded as STRING** | Type checks are explicit and identical on every engine instead of depending on three different type-inference algorithms. |
| **One engine interface, parity tests** | Validators never import an engine. Tests prove the same contract gives the same counts on all three, which is what makes fallback safe. |
| **Data failure ≠ Lambda failure** | Bad data is a business outcome: quarantine + report + SNS, return normally. Only infrastructure errors raise, so retries and the DLQ handle real outages, not bad files. |
| **EventBridge rule scoped to `landing/`** | Prevents the function's own output writes from re-triggering it. |
| **Bind parameters for rule values** | Patterns, value lists and bounds are never pasted into SQL text. |

## 11. Configuration reference

| Variable | Default | Meaning |
|---|---|---|
| `DQ_SIZE_THRESHOLD_MB` | `100` | above this, use the large-file chain |
| `DQ_SMALL_FILE_ENGINES` | `duckdb,pandas` | chain for small files |
| `DQ_LARGE_FILE_ENGINES` | `spark,pandas` | chain for large files |
| `DQ_CONFIG_LOCATION` | `config/sources` | folder or `s3://bucket/prefix/` with YAML contracts |
| `DQ_STORAGE_MODE` | `s3` | `s3` or `local` (buckets → folders) |
| `DQ_LOCAL_ROOT` | `local_s3` | root folder for local mode |
| `DQ_OUTPUT_BUCKET` | input bucket | where validated/quarantine/report objects go |
| `DQ_VALIDATED_PREFIX` / `DQ_QUARANTINE_PREFIX` / `DQ_REPORT_PREFIX` | `validated` / `quarantine` / `dq-reports` | output prefixes |
| `DQ_RESULT_TOPIC_ARN` | — | SNS topic for results (local mode: outbox folder if unset) |
| `DQ_WORK_DIR` | `/tmp/dq` | download + spill directory |
| `DQ_DUCKDB_MEMORY_LIMIT` | DuckDB default | e.g. `2GB` |
| `DQ_SPARK_MASTER` / `DQ_SPARK_DRIVER_MEMORY` | `local[*]` / `2g` | Spark tuning |
| `DQ_SIMULATE_ENGINE_FAILURE` | — | e.g. `spark` or `duckdb,spark` for fallback demos |
| `DQ_LOG_LEVEL` | `INFO` | JSON logs, CloudWatch Logs Insights-friendly |

---

**License:** MIT
