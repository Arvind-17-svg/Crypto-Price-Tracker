# Complaints Platform

A serverless AWS data pipeline that ingests **NHTSA vehicle safety complaints** daily, enriches the free-text
narratives with **Amazon Bedrock batch inference**, stores everything in **Apache Iceberg** tables queried
with **Athena**, and adds RAG search through a **Bedrock Knowledge Base** on S3 Vectors.

Built as a learning and portfolio project with a hard AWS budget of $20.

```
EventBridge Scheduler (daily)
  -> Lambda: NHTSA complaints file -> S3 bronze (one received date per run)
  -> Glue (PySpark): one row per complaint -> silver Iceberg table
  -> Bedrock batch inference: component, crash/fire/injury, severity, summary
  -> Lambda: JSON Schema validation -> gold Iceberg table / quarantine
  -> Athena -> dashboard   |   Bedrock Knowledge Base (S3 Vectors) -> RAG
Orchestration: Step Functions · Infra: Terraform · CI: GitHub Actions · Monitoring: CloudWatch
```

## Status

| Milestone | State |
| --- | --- |
| 1. Foundations: budget guardrails, bucket, IAM, ingest Lambda | Done (2026-12-02): three days in bronze, rerun overwrites with no duplicates |
| 2. Silver (Glue + Iceberg MERGE) | Done (2026-12-06): Athena shows one row per complaint; a rerun creates no snapshot |
| 3. Enrichment (Bedrock batch) | Not started |
| 4. Evaluation | Not started |
| 5. Orchestration and monitoring | Not started |
| 6. RAG | Not started |

## Data source

[NHTSA ODI complaints flat files](https://www.nhtsa.gov/nhtsa-datasets-and-apis), published daily
([field layout](https://static.nhtsa.gov/odi/ffdd/cmpl/CMPL.txt)). Each complaint has a narrative plus
labels the model never sees: the component involved and whether there was a crash, fire, injury or death.
Those labels are the ground truth for evaluating the LLM's output.

The project was first designed around CFPB consumer complaints. CFPB removed narratives from its API and
bulk files in August 2026, so it switched to NHTSA (see "What broke" below).

## Run it locally (no AWS needed)

```bash
make venv                          # .venv with dev dependencies
make test                          # unit tests: no network, no AWS
make lint
make ingest-local DATE=2026-11-16  # downloads NHTSA's file, writes data/local-lake/bronze/...
make silver-local DATE=2026-11-16  # previews that day's silver rows (plain Python, no Spark)
```

## Deploy (each step shows a plan first; nothing is applied without review)

```bash
cp .env.example .env               # fill in the CLI key and alert email (gitignored)
make bootstrap-plan                # budget + anomaly alerts, always first
make bootstrap-apply
make plan                          # bucket, IAM, kill switch, ingest Lambda, Glue job, Athena workgroup
make apply
make invoke-ingest DATE=2026-11-16
make run-silver DATE=2026-11-16    # Glue job: bronze day -> MERGE into complaints_silver
make silver-check                  # Athena: rows vs distinct complaints per day
make cost                          # project spend to date
```

### Silver design

The Glue job reads one bronze day and builds one row per complaint in plain Python on the Spark driver
(`src/transform/silver.py`). A day is a few hundred complaints, so this is fast, and every rule is unit-tested
without Spark. At larger volumes the same rules would move into DataFrame operations. Each row carries a
`record_hash` of its content. The job first selects incoming rows that are new or whose hash changed. If
there are none, it skips the MERGE. So a rerun of unchanged data creates no Iceberg snapshot and leaves
`ingested_at` alone. The tests run this exact MERGE SQL on DuckDB.

## Cost guardrails

- Monthly AWS budget with alerts at $5, $10 and $15, plus a forecast alert at $20 (credits excluded).
- At $18 a Budgets action automatically attaches a deny-all policy to every pipeline role and the CLI user.
- Cost Anomaly Detection emails about spikes. Lambdas have a concurrency of 1, logs expire after 14 days,
  temporary S3 data expires, and nothing always-on (NAT, OpenSearch, endpoints) is ever created.

## Results

Every number below comes from a real run (us-east-2).

**Milestone 1, bronze (ingest Lambda, NHTSA file published 2026-12-02 09:42 GMT, run 2026-12-03 UTC)**

| date_received | Source rows | Complaints |
| --- | --- | --- |
| 2026-11-16 | 492 | 333 |
| 2026-11-17 | 436 | 285 |
| 2026-11-18 | 440 | 284 |

Rerunning 2026-11-17 replaced its folder: still one data file and one manifest, 285 complaints.

**Milestone 2, silver (Glue 6.0 Flex, G.1X x 2, run 2026-12-06)**

| Run | Seconds | DPU-seconds | Result |
| --- | --- | --- | --- |
| 2026-11-16 | 102 | 162 | 333 rows merged |
| 2026-11-17 | 85 | 145 | 285 rows merged |
| 2026-11-18 | 112 | 172 | 284 rows merged |
| 2026-11-17 again | 131 | 191 | 0 new or changed rows, MERGE skipped |

Athena: `count(*)` equals `count(DISTINCT complaint_id)` for every day (333, 285, 284). The table has three
Iceberg snapshots, one `append` per day; the rerun added none.

**Late additions:** 2026-11-18 had 283 complaints in NHTSA's file of 2026-11-26 and 284 in the file of
2026-12-02, so a day can still grow more than 8 days later. A re-ingest picks such rows up: silver MERGEs
new or changed complaints only.

**Spend** (Cost Explorer, credits excluded, as of 2026-12-06): AWS Glue $0.04 in December for this project
so far. Cost data lags by up to a day, so the 2026-12-06 runs aren't included yet.

## What broke and how it was fixed

**Milestone 1: the planned data source lost its data.** The pipeline was designed around CFPB complaint
narratives. Checking the live API before writing code showed that no record had a narrative, and the
`has_narrative` filter was silently ignored. CFPB's own repository showed narratives had been removed
from the API ("Remove narratives", August 2026), and the bulk CSV no longer had the column either.
Lesson: verify the source with real requests before building on its documentation. The pipeline moved to
NHTSA complaints, which still publish narratives daily and come with better evaluation labels.

**Milestone 2: six narratives broke the bronze reader.** The first local run of three real days failed on
2026-11-17 with a JSON error. Six narratives contained U+2028 (a Unicode "line separator"). `json.dumps`
leaves that character unescaped, and Python's `str.splitlines()` treats it as a line break, so the reader cut
those records in half. The bronze files were correct; only the reader was wrong. It now splits on `"\n"`
only, and a regression test covers U+2028 and U+0085. Lesson: synthetic test data didn't catch this;
real data did, so run real days through every layer early.

**Milestone 2: Spark 4.1 couldn't plan the MERGE.** The first three Glue runs failed with
`[INTERNAL_ERROR] The Spark SQL phase planning failed` (cause: `No plan for TableReference ... complaints_silver`).
The job built the MERGE source as a temporary view over a query that also read the target table (to find
new or changed rows). Spark 4.1, used by Glue 6.0, keeps a reference to the table inside that view, and the
MERGE planner can't handle it. The job now uses that query only to collect the changed `complaint_id`s, then
builds the MERGE source from the in-memory rows. Lesson: DuckDB tests checked the SQL logic, not Spark's
planner. Engine-specific failures only show up on the real engine.
