# Design notes and review Q&A

This document explains *why* the framework is shaped the way it is, so the design can be defended in an architecture review or interview.

## 1. Problem statement

Files arrive from many producers, in different formats and sizes, at unpredictable times. Bad data that reaches the warehouse is expensive: it breaks downstream jobs, dashboards and regulatory reports, and is hard to unwind. We want:

1. **Validation at the point of arrival**, not hours later in a batch job.
2. **Contracts owned by the data producers/owners**, editable without a code change.
3. **Cost proportional to file size** — a 50 KB file should not pay for a Spark cluster.
4. **Resilience** — one engine failing must not stop validation.
5. **Clear outcomes** — every file ends up in exactly one place with a machine-readable report and an event.

## 2. Key decisions

### 2.1 Event-driven trigger: EventBridge first, SNS/SQS supported
- **S3 → EventBridge** decouples the bucket from consumers. Rules filter by prefix, suffix or size in the event pattern; adding a second consumer (e.g. a catalog updater) needs no bucket change, unlike classic S3 notifications, where one prefix/event combination can only target one destination.
- **SNS** is supported for producers that are not S3-native or want to announce a file explicitly (with `source_name`).
- **SQS** envelopes are supported so the function can sit behind a queue for buffering/back-pressure if volume grows.
- The parser normalizes all of them into a single `FileRef`, so the rest of the code does not care how the event arrived. The `trigger` field (`sns>s3`, `sqs>s3`) records the delivery path for debugging.

### 2.2 Size routing uses metadata, not an engine
The original idea was to "check the size with DuckDB". Measuring a file by opening it costs the I/O and memory we are trying to budget, so the size comes from:
1. `detail.object.size` in the EventBridge event (free), else
2. `s3:HeadObject` (one cheap API call), else
3. `os.stat` locally.

DuckDB is then the *processing* engine for files under the threshold.

### 2.3 Why DuckDB for small/medium files
- Runs in-process: no cluster, no JVM, ~20 MB wheel, cold start in milliseconds.
- Columnar and vectorized — typically far faster than pandas for aggregations like `GROUP BY ... HAVING COUNT(*) > 1`.
- Can spill to `/tmp` (`temp_directory`) instead of failing with OOM.
- The file is materialized once into an in-memory table; every check scans the compressed table, not the CSV.

### 2.4 Why PySpark for large files — and its limits
- Parallel CSV parsing and out-of-core processing across all vCPUs of the Lambda.
- Runs in **local mode** inside a container image (the AWS-documented "Spark on AWS Lambda" pattern). Lambda gives up to 10 GB memory, 6 vCPUs, 10 GB `/tmp`, 15 minutes.
- Cold start costs JVM start-up (~5–15 s). Mitigation: the `SparkSession` is a module-level singleton, so warm invocations reuse it; provisioned concurrency can remove cold starts entirely for predictable feeds.
- **Ceiling:** for files beyond what one Lambda can process in 15 minutes (multi-GB to tens of GB), the right move is to hand off to **AWS Glue** or **EMR Serverless** with the *same* engine code. Because engines are pluggable (`register_engine`), a `glue` engine that submits a job and polls for results slots into `DQ_LARGE_FILE_ENGINES` without touching validators.

### 2.5 Why pandas as the final fallback
pandas has the fewest dependencies of the three. If DuckDB's native library fails to load, or the JVM cannot start (missing Java, memory pressure), pandas usually still works. It is fully in-memory, so on a very large file it can OOM — that is recorded as a failed attempt, and the run ends in `ERROR` (file left in `landing/` for retry), never in a false `PASSED`.

### 2.6 What triggers a fallback vs what doesn't
| Situation | Behaviour | Why |
|---|---|---|
| Engine library missing / JVM won't start | next engine | infrastructure problem |
| File can't be loaded by this engine | next engine | another reader may cope |
| Crash or OOM mid-validation | next engine | the engine failed, not the data |
| A rule has bad config (invalid regex, bad SQL) | rule = `error`, **no** fallback | another engine would fail the same way; fix the YAML |
| A rule isn't supported by the engine (`sql_expression` on pandas) | rule = `skipped` | the report is explicit about what was not checked |

### 2.7 Engine parity is a tested guarantee
Fallback is only safe if every engine gives the same verdict. So:
- CSV is loaded **all-STRING** on every engine; types are checked explicitly by the framework instead of trusting three different inference algorithms (DuckDB rounds `'12.5'` → 13 when cast to integer, Spark truncates to 12, pandas infers float — the integer check therefore uses one regex everywhere).
- Empty CSV fields are NULL on every engine.
- `tests/test_engine_parity.py` runs the same broken files through DuckDB, Spark and pandas and asserts identical failure counts per rule.

### 2.8 Data failure is not a Lambda failure
A file that fails validation is a correct, successful run of the validator. The function returns normally, the file is quarantined, and an SNS event goes out. Only unexpected infrastructure errors propagate, which is what makes EventBridge retries and the DLQ meaningful: anything in the DLQ is an outage to investigate, not a bad file.

### 2.9 Routing and idempotency
- Outputs go under `validated/`, `quarantine/`, `dq-reports/` — the EventBridge rule only matches `landing/`, so the function never triggers itself.
- Outputs are date-partitioned (`yyyy/mm/dd`). Re-processing the same file overwrites the same routed object and adds a new report with a new `run_id`, so reruns are safe and auditable.
- `ERROR` leaves the file in place so it can be re-driven after the cause is fixed.

### 2.10 Security
- Rule values (regex patterns, accepted values, bounds) are passed as **bind parameters** to DuckDB and Spark SQL, never concatenated into SQL.
- `sql_expression` is embedded by design: contracts are reviewed config in a repo (treat them like code — PR review, CODEOWNERS), not user input.
- Least-privilege IAM in the template: CRUD on the landing bucket and publish on one topic.
- Bucket is encrypted and blocks public access.

## 3. Likely review questions

**Q: Why not just use Great Expectations, Deequ or Soda?**
They are good tools; this framework is deliberately smaller. Deequ is Spark-only (JVM for every file), Great Expectations brings a large dependency tree and its own config model. The goal here was a Lambda-sized footprint, size-aware engine choice and a single YAML contract across three engines. The engine interface would let you wrap any of them as another engine.

**Q: Why 100 MB?**
It is a starting point, not a law — it is an environment variable. Below roughly that size DuckDB in a 4 GB Lambda finishes in a second or two; the Spark JVM start-up alone would take longer. The right number comes from measuring your files: the report records engine and `duration_ms` per attempt, so you can tune the threshold from real data.

**Q: What happens with a 30 GB file?**
It exceeds a sensible single-Lambda budget. Set `DQ_LARGE_FILE_ENGINES=glue,spark,pandas` with a Glue/EMR Serverless engine that submits and polls, or route large files to a Step Functions workflow from the EventBridge rule using a size filter in the event pattern.

**Q: How do you avoid duplicate processing?**
EventBridge delivers at least once. Processing is idempotent (same routed key, new report). If strict exactly-once matters, add a DynamoDB conditional write on `bucket/key/etag` before processing.

**Q: How do data owners change rules safely?**
Contracts live in Git. A PR changes YAML; CI runs `ConfigRegistry.load` (fails fast on unknown types, missing fields, duplicate rule names) plus the test suite, then syncs YAML to `s3://…/contracts/`. The Lambda reads contracts from S3 on cold start — no redeploy.

**Q: How do you observe it?**
JSON logs (CloudWatch Logs Insights can query `status`, `engine`, `ms` directly), one JSON report per file in S3 (queryable with Athena), and SNS results that can feed a metrics subscriber. A natural next step is CloudWatch Embedded Metric Format for `failed_checks` and `duration_ms` per source.

**Q: Why copy instead of move?**
Copy-then-optionally-delete keeps the landing object until outputs are safely written; with S3 Versioning and a lifecycle rule on `landing/`, it also gives a recovery window. `CopyObject` handles objects up to 5 GB in one call; beyond that, use multipart copy.

## 4. Known limitations and roadmap
- `sql_expression` is not evaluated on the pandas fallback (reported as `skipped`).
- Date columns expect ISO `YYYY-MM-DD`; custom formats are a natural extension.
- Failing row samples are not yet attached to reports (add a `sample_violations(where, limit)` engine primitive).
- Cross-file rules (referential integrity against a reference table) need a lookup source.
- Add a Glue/EMR Serverless engine for files beyond Lambda limits.
