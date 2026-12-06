# Project Context: LLM-Enriched Complaints Data Platform

## Purpose

A portfolio and learning project: a serverless AWS pipeline that ingests NHTSA vehicle safety complaints daily,
enriches the free-text narratives with Amazon Bedrock batch inference into structured fields, stores the
results in Iceberg tables queryable with Athena, and adds RAG search through a Bedrock Knowledge Base.

(Originally planned on CFPB consumer complaints. CFPB removed narratives from its API and bulk files in
August 2026, so the project switched to NHTSA. See "Data source".)

Two goals matter equally:
1. A working, reproducible pipeline.
2. I understand every component well enough to explain it in a data engineering interview.

## About me (the developer)

- Data engineer. Strong in Python, SQL, PySpark, dbt, Airflow, Snowflake and Databricks.
- AWS: hands-on with S3. Glue and EMR from coursework only. Bedrock is new to me.
- Explain AWS-specific concepts briefly when you introduce them (IAM roles, Glue Data Catalog,
  Iceberg on S3, Step Functions states, Bedrock batch jobs, S3 Vectors).

## How to work with me

- Propose a short plan before multi-file changes or any new AWS resource, and wait for my OK.
- Never create, modify or delete AWS resources without my explicit confirmation.
  Before every `terraform apply`, show me the `terraform plan` output and the expected cost, then wait for my OK.
  Apply only the saved plan file I approved.
- Build in small, testable increments, one milestone at a time.
- Never invent results. Every metric in the README must come from an actual run.
- If unsure about an AWS API, parameter, quota or model ID, check current AWS documentation instead of guessing.
- Keep explanations short, and link the relevant AWS doc page.

## Architecture

```
EventBridge Scheduler (daily, created DISABLED)
  -> Lambda: download NHTSA's complaints file, keep one received-date's vehicle complaints -> S3 bronze
  -> Glue job (PySpark): clean, one row per complaint (ODINO), map components -> silver Iceberg table
  -> Lambda: select silver rows not yet enriched for the current prompt_version -> JSONL
  -> Bedrock batch inference (extract fields as JSON)
  -> Lambda: validate output against JSON Schema -> Parquet staging in S3
  -> Athena MERGE INTO gold Iceberg table / INSERT INTO quarantine table
  -> Athena queries -> dashboard (Streamlit or notebook, run locally)
  -> Bedrock Knowledge Base over narratives (S3 Vectors) -> RAG search
Orchestration: Step Functions | Infra: Terraform | CI: GitHub Actions | Monitoring: CloudWatch
```

Region: **us-east-2** (Ohio). The university's SCP blocks Lambda, Glue, Athena, Bedrock and the other regional
services in every other region (checked 2026-12-02). Global services (IAM, Budgets, Cost Explorer) work as usual;
`infra/bootstrap` keeps its provider in us-east-1, where those global APIs live.

## Data source

**NHTSA Office of Defects Investigation (ODI) complaints flat file**, public data, published daily.
- Field layout: https://static.nhtsa.gov/odi/ffdd/cmpl/CMPL.txt (51 tab-delimited fields, UTF-8, dates YYYYMMDD,
  no header row). Datasets page: https://www.nhtsa.gov/nhtsa-datasets-and-apis
- Files: `https://static.nhtsa.gov/odi/ffdd/cmpl/COMPLAINTS_RECEIVED_<start>-<end>.zip`, split into 5-year chunks
  by received date (2020-2024, 2025-2029, ...). The current chunk is named after the latest year so far
  (e.g. `2025-2026` in 2026), so the ingest code works out the name from the run date and tries candidates.
  Don't use `FLAT_CMPL.zip` (everything since 1995; far too big for a daily pull).
- Facts measured on 2026-11-26 (from the 2025-2026 file, 43 MB zipped):
  - About 220 complaints a day (weekdays 250-330, weekends 100-140). Every complaint has a narrative
    (`CDESCR`, median 562 chars, capped at 2048 by NHTSA).
  - One row per complaint *component*: `ODINO` (complaint number) repeats; 33% of complaints have more than one
    component. `CMPLID` is unique per row but NHTSA says it can change, so never key on it.
  - `DATEA` (date added) equals `LDATE` (date received) on every row.
  - The newest days are incomplete: two days after a date, it had about two-thirds of a normal day's
    complaints. So ingestion runs with a lag, `INGEST_LAG_DAYS` (default 7). Re-measure this.
    Measured 2026-12-06: 2026-11-18 went from 283 complaints (file of 11-26) to 284 (file of 12-02), so days
    still grow slightly after 8 days. Silver MERGE picks up late rows on a re-ingest.
- **Grain and keys:** a complaint is `ODINO`. A day is `LDATE` (`date_received`).
- **Scope:** vehicle complaints only (`PROD_TYPE = 'V'`). Tires, equipment and child seats use different
  component lists.
- **Ground-truth labels** (never shown to the model): `COMPDESC` (component, e.g. `ENGINE:COOLING SYSTEM`),
  `CRASH` and `FIRE` (Y/N), `INJURED` and `DEATHS` (counts).
- **Component taxonomy:** the top level of `COMPDESC` (before the first `:`) has overlapping names
  (e.g. `ENGINE` and `ENGINE AND ENGINE COOLING`). `config/components.yaml` maps raw top-level names to a
  smaller set of component groups. The prompt, the JSON Schema enum and the evaluation all read that file.
- **Personal data:**
  - Ingestion drops `VEHICLE_OPERATOR` (a driver's name) and `DEALER_TEL` before anything is written.
  - Silver also excludes `VIN`, `CITY` and the dealer fields.
  - Narratives contain NHTSA redactions such as `[XXX]`. Keep them as-is; never try to reconstruct redacted data.
- When a day has more than `MAX_RECORDS_PER_RUN` complaints, keep the first N by numeric `ODINO` (with all their
  component rows), so reruns pick the same records.
- Download with retries and exponential backoff, and respect the volume caps below.

## AWS services

| Service | Role |
| --- | --- |
| S3 | Bronze, silver and gold storage; batch inference input and output |
| Lambda | Ingestion, output validation, light transforms |
| EventBridge Scheduler | Daily trigger |
| Glue (PySpark) + Glue Data Catalog | Bronze-to-silver transform; table metadata |
| Apache Iceberg | Table format for silver and gold (MERGE, time travel, schema evolution) |
| Athena | SQL over the lake; MERGE into gold from Parquet staging |
| Bedrock batch inference | LLM enrichment (cheaper than on-demand; minimum 100 records per job) |
| Bedrock Knowledge Base + S3 Vectors | Managed RAG over narratives |
| Step Functions (Standard) | Orchestration; Wait -> describe job -> Choice loop for batch jobs (they can run for hours) |
| CloudWatch | Logs, metrics (including Bedrock batch metrics), alarms |
| IAM | Least-privilege roles per component |

## Data layers and schemas

- **Bronze:** `s3://<bucket>/bronze/complaints/date_received=YYYY-MM-DD/part-000.jsonl.gz` plus `_manifest.json`.
  One JSON object per source row, with NHTSA's field names and values as published (strings), minus the
  dropped personal-data fields. Rerunning a day replaces that day's folder (no duplicates; the content can
  change only if NHTSA changed the source records).
- **Silver:** `complaints_silver` (Iceberg). Grain: one row per `complaint_id` (= `ODINO`).
  Columns: complaint_id (key), date_received, mfr_name, make, model, model_year (null when 9999),
  components (array of raw `COMPDESC`), component_groups (array, mapped through `config/components.yaml`),
  crash, fire, injured, deaths, state, miles and vehicle_speed (null when 0, which NHTSA uses for "not provided"),
  narrative, record_hash (sha256 of the content columns), ingested_at.
  Partitioned by month of date_received. The Glue job MERGEs only rows that are new or whose record_hash
  changed, so a rerun of unchanged data writes nothing (no new Iceberg snapshot, ingested_at unchanged).
  Glue 5.0+ ignores the old continuous-log arguments; the job uses `--custom-logGroup-prefix`, which makes Glue
  create `<prefix>/error` and `<prefix>/output` (seen on the first run). Terraform imports both with 14-day retention.
- **Gold:** `complaints_enriched` (Iceberg). Grain: one row per `complaint_id`.
  Silver columns + LLM fields (below) + prompt_version, model_id, enriched_at.
- **Quarantine:** `enrichment_failures`. complaint_id, raw_model_output, error, prompt_version, failed_at.
- **Evaluation:** `eval_results`. run_id, eval_set_id, prompt_version, model_id, n_records,
  component_accuracy, component_macro_f1, crash_f1, fire_f1, injury_f1,
  est_cost_per_1k_batch, est_cost_per_1k_on_demand, run_at.
  `eval_set_id` names a fixed, frozen sample of complaint_ids, so different prompt versions are compared on
  the same records.

## LLM extraction spec

- Input to the model: the narrative only. Do NOT include `COMPDESC`, `CRASH`, `FIRE`, `INJURED` or `DEATHS`
  in the prompt; they are the ground truth for evaluation.
- Output must be strict JSON matching this schema:

```json
{
  "predicted_component": "one of the component groups in config/components.yaml",
  "crash": "true | false (the narrative describes a crash)",
  "fire": "true | false (the narrative describes a fire)",
  "injury": "true | false (anyone was hurt)",
  "severity": "low | medium | high",
  "root_cause": "short phrase",
  "summary": "30 words or fewer"
}
```

- Validate every output against a JSON Schema in `src/common/schemas/`. Invalid output goes to quarantine;
  never silently drop or "fix" it.
- Prompts live in `prompts/` and are versioned (`extraction_v1.txt`, `extraction_v2.txt`, ...).
- Record prompt_version and model_id on every gold and quarantine row.
- In the batch JSONL, set `recordId = complaint_id`. Output order isn't guaranteed, so join on recordId.
  Records that Bedrock returns with an error instead of model output also go to quarantine.
- Ground truth exists for `predicted_component` (NHTSA's component groups), `crash`, `fire` and `injury`
  (`INJURED > 0`). A component prediction counts as correct if it matches any of the complaint's groups.
  Complaints whose only group is "UNKNOWN OR OTHER" are left out of component scoring. `severity`,
  `root_cause` and `summary` have no ground truth; say so in the README and spot-check them by hand at most.

## Engineering rules

- **Idempotency:** every job takes a run-date parameter (never `datetime.now()` to decide what to process).
  Load silver and gold with Iceberg MERGE on complaint_id. Rerunning a day must not create duplicates.
- **Enrich once:** LLM output isn't deterministic, so never re-enrich a complaint_id that already has a gold row
  for the current prompt_version. A rerun therefore sends nothing to Bedrock and leaves gold unchanged.
  Re-enrichment happens only when the prompt_version changes, and only after I approve it.
- **Deterministic paths:** bronze is keyed by date; enrichment input/output is keyed by `run_id`.
- **Retries:** exponential backoff for NHTSA downloads and AWS calls.
- **Batch minimum:** Bedrock batch jobs need at least 100 records. Each enrichment run selects all silver rows
  not yet in gold (up to the cap). If there are fewer than 100, skip the run and log it; they wait for the next one.
- **Packaging:** Lambda code uses only the standard library plus boto3 (built into the Lambda runtime), so the
  zip needs no layer. Terraform builds the zip from `src/`. Lambda settings come from `config/pipeline.yaml`,
  which Terraform reads and passes in as environment variables; Lambda code reads only environment variables.
  Glue scripts are uploaded to S3.
- **CI:** GitHub Actions runs lint and tests only, with no AWS credentials. If it ever deploys, it uses GitHub
  OIDC to assume a role, never stored keys.
- **Config:** `config/*.yaml` plus environment variables. No secrets in code. Pipeline components use IAM roles,
  never access keys.
- **Local CLI credentials (the one exception):** the AWS account is a university-managed member account whose
  SCPs block Identity Center and console users. So my laptop uses one IAM user, `Complaint-DataPlatform`, with a
  CLI access key stored in the project's `.env` (gitignored, chmod 600, loaded by the Makefile). `.env.example`
  is the committed template. A local git pre-commit hook blocks committing `.env` or anything that looks like an
  AWS key. Never read, print, log or copy `.env` values. The user is covered by the budget kill switch, and the
  key is deleted at project end.
- **Code style:** Python 3.11+, type hints, small functions, structured logging, `ruff` for lint and format.
- **Tests:** `pytest` for transforms, JSONL building, output parsing and validation. Keep tests runnable
  locally without AWS where possible: local PySpark or PyIceberg (SQLite catalog) for MERGE logic, and
  `moto` for S3/boto3 code. Tests must never call real AWS or Bedrock.
- **Tags:** every resource gets `project=complaints-platform`, set once through the AWS provider's `default_tags`.
- **Infrastructure as code (Terraform):** all long-lived AWS resources are defined in Terraform. Never create them
  by hand in the console, or with boto3/CLI scripts.
  - `infra/bootstrap/`: its own root with its own state. Holds the AWS Budgets budget and the Cost Anomaly Detection
    monitor. Applied first, before anything else, and destroyed last, after the final bill has settled.
  - `infra/main/`: everything else, kept small: `main.tf` (provider, shared settings), `storage.tf`, `lambda.tf`
    (each Lambda with its role and log group), `kill_switch.tf` (the Budgets action that blocks the pipeline
    roles). Add a file only for a new area (e.g. `glue.tf`, `bedrock.tf`, `orchestration.tf`).
  - Keep Terraform simple: read settings from `config/pipeline.yaml` instead of adding variables, and only add a
    variable when a value genuinely differs between runs.
  - State is local (`terraform.tfstate`, gitignored). Commit `.terraform.lock.hcl`. The alert email comes from
    `TF_VAR_alert_email` in `.env`.
  - Pin the AWS provider to a major version. Check that a resource exists in that provider version before using
    it (e.g. S3 Vectors, Knowledge Base with S3 Vectors).
  - Runtime objects are created by pipeline code, not Terraform: Bedrock batch jobs, Iceberg tables (Athena DDL),
    Iceberg data files, Knowledge Base sync jobs.
  - `terraform state list` is the inventory of what exists. There is no separate resources list.

## Cost guardrails (hard rules)

- **Total project budget: $10-20 of AWS usage, counting credits as real money.** Hard stop at $20.
- Create an AWS Budgets cost budget before any other resource, with alerts at $5, $10 and $15 (actual spend)
  and a forecast alert at $20. Set it to EXCLUDE credits, so it tracks usage before credits are applied;
  otherwise credits offset the spend and the alerts never fire.
- Before each milestone, estimate its cost. If spend so far plus the estimate would pass $15, stop and ask me.
- Report the month-to-date spend (from Cost Explorer) at the end of each milestone.
- NEVER create an OpenSearch Serverless collection (it has an always-on minimum cost of hundreds of
  dollars a month). The Knowledge Base vector store must be S3 Vectors.
- Use Bedrock batch inference for enrichment. On-demand calls only for small tests (under 20 calls).
- Use a small, low-cost model for extraction. Confirm the model ID and batch support in the region first.
- Volume caps (counted in complaints, i.e. distinct `ODINO`): `MAX_RECORDS_PER_RUN=500` by default; total dataset
  capped at 5,000 complaints unless I raise it. The ingest Lambda adds up the bronze manifests and stops at the
  total cap, even if the schedule keeps firing.
- Prefer Lambda (with pandas or DuckDB) for light steps. Glue jobs use minimum workers and a timeout.
- Keep teardown working at all times: `make destroy` runs `terraform destroy` on `infra/main`, after a cleanup step
  for runtime objects Terraform doesn't manage. Remind me to delete the Knowledge Base when it's idle.

### Automatic backstops (created in milestone 1, before anything that costs money)

Budget alerts can arrive hours late, so they're not a hard stop on their own. Add these backstops:
- **Budgets action at $18:** attaches a deny-all IAM policy to the pipeline roles (Lambda, Glue, Step Functions,
  Bedrock batch service role) so nothing more can run. Show me the policy before creating it.
- **Cost Anomaly Detection** monitor with an email subscription (free).
- **EventBridge schedule is created DISABLED.** Enable it only for the milestone 5 acceptance run, then
  disable it again. Never leave it running unattended.
- **Lambda:** reserved concurrency 1 per function, timeouts no longer than 5 minutes, no provisioned concurrency.
- **Glue:** G.1X, 2 workers, job timeout 10 minutes, max concurrent runs 1. Use the Flex execution class if
  Iceberg works with it on the chosen Glue version. No crawlers, interactive sessions or dev endpoints.
- **Step Functions:** Standard workflow. The batch polling loop waits at least 10 minutes between checks and
  fails after 150 iterations (about 25 hours), so a stuck job can't loop forever.
- **Bedrock:** at most one batch job in flight. Enforce the per-job record cap in code before submitting.
  No provisioned throughput. Knowledge Base ingestion covers only records already in gold (5,000 max).
- **Athena:** a dedicated workgroup with a per-query bytes-scanned limit (1 GB) and enforced settings.
  Query results expire after 7 days.
- **S3:** versioning off, SSE-S3 encryption (no customer-managed KMS keys), and lifecycle rules: batch
  input/output and staging prefixes expire after 30 days. Expire old Iceberg snapshots after each milestone.
- **CloudWatch:** log retention 14 days on every log group. At most 10 alarms and 3 dashboards (free tier).
- **Never create:** NAT gateways, VPC endpoints or any VPC-attached resource, OpenSearch (any kind), QuickSight,
  SageMaker endpoints, Secrets Manager secrets, provisioned throughput, or EC2 instances.
- `make cost` prints month-to-date spend by service from Cost Explorer. Each Cost Explorer API call costs
  $0.01, so call it only at milestone end or when I ask.

## Repository layout

```
complaints-platform/
|-- CLAUDE.md               # imports this file: @context.md
|-- context.md
|-- README.md               # architecture, how to run, results (real numbers only)
|-- Makefile                # test, lint, plan, apply, deploy, destroy, cost
|-- infra/
|   |-- bootstrap/          # Terraform: budget + anomaly monitor (applied first, destroyed last)
|   `-- main/               # Terraform: everything else (main, storage, lambda, kill_switch)
|-- src/
|   |-- ingest/             # Lambda: NHTSA complaints file -> bronze
|   |-- transform/          # Glue job: bronze -> silver
|   |-- enrich/             # JSONL builder, batch submit/poll, output parser + validation
|   |-- evaluate/           # predictions vs NHTSA labels
|   `-- common/             # config, logging, S3 helpers, schemas
|-- prompts/
|-- orchestration/          # Step Functions definition
|-- config/
`-- tests/
```

## Milestones and acceptance criteria

1. **Foundations:** Terraform for the budget and backstops (bootstrap first), the S3 bucket and IAM roles;
   ingestion Lambda writes one day to bronze. *Done when:* three days are in bronze, and rerunning a day overwrites it with no duplicates.
2. **Silver:** Glue job writes the silver Iceberg table, registered in the Glue Data Catalog, using MERGE.
   *Done when:* Athena returns deduplicated rows, and a rerun changes nothing.
3. **Enrichment:** prompt v1, JSONL builder, batch job submit and poll, output parsing with validation,
   gold MERGE and quarantine. *Done when:* gold rows carry prompt_version and model_id, and failures land
   in quarantine.
4. **Evaluation:** component accuracy, macro-F1 and a confusion matrix (on single-group complaints) for
   predicted_component vs. NHTSA's component groups; precision, recall and F1 for crash, fire and injury;
   plus estimated cost per 1,000 records for batch vs. on-demand. *Done when:* the numbers are in the README,
   from a real run.
5. **Orchestration and monitoring:** Step Functions runs ingest -> transform -> enrich -> validate on a daily
   EventBridge schedule, with CloudWatch alarms on failure. *Done when:* one scheduled end-to-end run succeeds.
6. **RAG:** Bedrock Knowledge Base over the narratives using S3 Vectors, with metadata filters
   (component group, make, model year, state, date). Write one document per narrative with a `.metadata.json` sidecar for the filters.
   *Done when:* example queries are documented, with a short comparison against a local BM25 baseline
   (e.g. `rank_bm25`) on the same queries (S3 Vectors is vector-only). Then delete the Knowledge Base, or ask me.

**Stretch:** a text-to-SQL assistant over the Athena tables using Bedrock tool use.

## Interview readiness

After each milestone, add a short README section: what was built, one design decision and its trade-off,
and one thing that broke and how it was fixed.

## Verify before building

- NHTSA file names and field layout (`CMPL.txt` has a change log; field 50-51 were added in April 2026).
- Bedrock model access, model IDs, batch inference support and input format in the chosen region.
- Knowledge Base support for S3 Vectors in the chosen region.
- Which services my AWS account plan (Free vs. Paid) can use, and which ones the university's service control
  policies (SCPs) block. Check this with read-only calls before planning each milestone.
- How many days until a received date stops growing in NHTSA's file (sets `INGEST_LAG_DAYS`). Record each
  ingested day's complaint count in its manifest and compare reruns.
- The current Glue version, its Iceberg support (`--datalake-formats iceberg`), and whether Flex works with it.
- Bedrock batch limits: minimum and maximum records per job, and maximum input file size.

## Teardown

1. Stop the schedule, and wait for any running Step Functions execution or Bedrock batch job to finish or be stopped.
2. Delete runtime objects Terraform doesn't manage: Iceberg tables created with Athena DDL and anything the Knowledge
   Base created outside Terraform.
3. `terraform destroy` in `infra/main`. Terraform works out the order from dependencies; the S3 bucket uses
   `force_destroy` so it can be deleted with objects inside.
4. Keep `infra/bootstrap` (the budget) until the final bill has settled, then destroy it.
5. Delete the `Complaint-DataPlatform` access key (and the user) in IAM.
