# Terraform workflow: plan writes a plan file, you review it, apply runs exactly that file.
# Nothing here creates AWS resources except the *-apply and destroy targets.

TF            ?= terraform
BOOT          := infra/bootstrap
MAIN          := infra/main
PROJECT_START ?= 2026-11-26

# Load credentials and settings from .env (gitignored). Only non-empty values are exported, because an
# empty AWS_ACCESS_KEY_ID would hide any other credential source.
ifneq (,$(wildcard .env))
include .env
ENV_VARS := AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_DEFAULT_REGION AWS_REGION TF_VAR_alert_email
$(foreach v,$(ENV_VARS),$(if $(strip $($(v))),$(eval export $(v))))
endif

PY   := .venv/bin/python
RUFF := .venv/bin/ruff
DATE ?=

.DEFAULT_GOAL := help
.PHONY: help venv test lint format ingest-local invoke-ingest silver-local run-silver athena silver-check status \
        fmt fmt-check init validate check-env whoami \
        bootstrap-plan bootstrap-apply plan apply destroy-plan destroy cost

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(firstword $(MAKEFILE_LIST)) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

# ---- Python --------------------------------------------------------------------------------------

venv: ## Create .venv and install dev dependencies
	python3.12 -m venv .venv
	$(PY) -m pip install -q --upgrade pip
	$(PY) -m pip install -q -e ".[dev]"

test: ## Run unit tests (no network, no AWS)
	$(PY) -m pytest

lint: ## Lint and check formatting (Python + Terraform)
	$(RUFF) check src tests scripts
	$(RUFF) format --check src tests scripts
	$(TF) fmt -recursive -check infra

format: ## Auto-format Python and Terraform
	$(RUFF) check --fix src tests scripts
	$(RUFF) format src tests scripts
	$(TF) fmt -recursive infra

ingest-local: ## Ingest one day to data/local-lake, no AWS (DATE=YYYY-MM-DD)
	@test -n "$(DATE)" || { echo "Usage: make ingest-local DATE=YYYY-MM-DD"; exit 1; }
	cd src && ../$(PY) -m ingest --date-received $(DATE) --out ../data/local-lake

invoke-ingest: check-env ## Run the deployed ingest Lambda for one day (DATE=YYYY-MM-DD)
	@test -n "$(DATE)" || { echo "Usage: make invoke-ingest DATE=YYYY-MM-DD"; exit 1; }
	aws lambda invoke --function-name $$($(TF) -chdir=$(MAIN) output -raw ingest_function_name) \
	  --cli-binary-format raw-in-base64-out --payload '{"date_received":"$(DATE)"}' /dev/stdout

silver-local: ## Preview the silver transform on a local bronze day, no Spark/AWS (DATE=YYYY-MM-DD)
	@test -n "$(DATE)" || { echo "Usage: make silver-local DATE=YYYY-MM-DD"; exit 1; }
	cd src && ../$(PY) -m transform --date-received $(DATE)

run-silver: check-env ## Run the Glue silver job for one day and wait (DATE=YYYY-MM-DD)
	@test -n "$(DATE)" || { echo "Usage: make run-silver DATE=YYYY-MM-DD"; exit 1; }
	$(PY) scripts/run_glue.py $$($(TF) -chdir=$(MAIN) output -raw glue_job_name) $(DATE)

SQL ?=
athena: check-env ## Run one Athena query in the capped workgroup (SQL="SELECT ...")
	@test -n "$(SQL)" || { echo 'Usage: make athena SQL="SELECT ..."'; exit 1; }
	$(PY) scripts/athena.py $$($(TF) -chdir=$(MAIN) output -raw athena_workgroup) \
	  $$($(TF) -chdir=$(MAIN) output -raw glue_database) "$(SQL)"

silver-check: ## Athena: rows vs distinct complaints per day (the two must match)
	@$(MAKE) --no-print-directory athena SQL="SELECT date_received, count(*) AS row_count, \
	  count(DISTINCT complaint_id) AS complaints FROM complaints_silver GROUP BY 1 ORDER BY 1"

status: check-env ## Show bronze files, recent Glue runs and Glue log groups (read-only, free)
	@echo "== bronze"
	@aws s3 ls --recursive s3://$$($(TF) -chdir=$(MAIN) output -raw lake_bucket)/bronze/
	@echo "== glue runs (newest first)"
	@aws glue get-job-runs --job-name $$($(TF) -chdir=$(MAIN) output -raw glue_job_name) --max-results 10 \
	  --query 'JobRuns[].[StartedOn,Arguments."--DATE_RECEIVED",JobRunState,ExecutionTime,DPUSeconds]' --output table
	@echo "== glue log groups"
	@aws logs describe-log-groups --log-group-name-prefix /aws-glue/jobs/$$($(TF) -chdir=$(MAIN) output -raw glue_job_name) \
	  --query 'logGroups[].[logGroupName,retentionInDays,storedBytes]' --output table

glue-errors: check-env ## Show the last Glue run's error and its recent error-log lines (read-only)
	@job=$$($(TF) -chdir=$(MAIN) output -raw glue_job_name); \
	aws glue get-job-runs --job-name $$job --max-results 1 --query 'JobRuns[0].[Id,ErrorMessage]' --output text; \
	aws logs filter-log-events --log-group-name /aws-glue/jobs/$$job/error --limit 200 \
	  --filter-pattern '?Error ?Exception ?Traceback ?error' --query 'events[].message' --output text | tail -c 6000

# ---- Terraform -----------------------------------------------------------------------------------

fmt: ## Format all Terraform files
	$(TF) fmt -recursive infra

fmt-check: ## Fail if any Terraform file isn't formatted (for CI)
	$(TF) fmt -recursive -check infra

init: ## Download providers for both roots (no AWS calls)
	$(TF) -chdir=$(BOOT) init -input=false
	$(TF) -chdir=$(MAIN) init -input=false

validate: init ## Check syntax and types (no AWS calls)
	$(TF) -chdir=$(BOOT) validate
	$(TF) -chdir=$(MAIN) validate

check-env: ## Check .env has the key and alert email (prints no values)
	@test -f .env || { echo "Missing .env. Run: cp .env.example .env && chmod 600 .env"; exit 1; }
	@test -n "$(strip $(AWS_ACCESS_KEY_ID))"     || { echo "AWS_ACCESS_KEY_ID is empty in .env"; exit 1; }
	@test -n "$(strip $(AWS_SECRET_ACCESS_KEY))" || { echo "AWS_SECRET_ACCESS_KEY is empty in .env"; exit 1; }
	@test -n "$(strip $(TF_VAR_alert_email))"    || { echo "TF_VAR_alert_email is empty in .env"; exit 1; }
	@! grep -qE "^[A-Z_]+=[\"']" .env || { echo "Remove the quotes around values in .env (Make keeps them)"; exit 1; }
	@echo ".env OK"

whoami: check-env ## Show which AWS identity the key belongs to
	aws sts get-caller-identity --query '{Account:Account,Arn:Arn}' --output table

# ---- Step 1: budget and anomaly monitor (always first) -------------------------------------------

bootstrap-plan: check-env ## Plan the budget + anomaly monitor (reads AWS, creates nothing)
	$(TF) -chdir=$(BOOT) plan -input=false -out=tfplan

bootstrap-apply: ## Apply the reviewed bootstrap plan
	$(TF) -chdir=$(BOOT) apply -input=false tfplan
	rm -f $(BOOT)/tfplan

# ---- Step 2: everything else ---------------------------------------------------------------------

plan: check-env ## Plan infra/main (reads AWS, creates nothing)
	$(TF) -chdir=$(MAIN) plan -input=false -out=tfplan

apply: ## Apply the reviewed infra/main plan
	$(TF) -chdir=$(MAIN) apply -input=false tfplan
	rm -f $(MAIN)/tfplan

destroy-plan: ## Plan deletion of everything in infra/main (keeps the budget)
	$(TF) -chdir=$(MAIN) plan -destroy -input=false -out=tfplan-destroy

destroy: ## Run the reviewed destroy plan
	$(TF) -chdir=$(MAIN) apply -input=false tfplan-destroy
	rm -f $(MAIN)/tfplan-destroy

# ---- Spend ---------------------------------------------------------------------------------------

# Running total since PROJECT_START, by service, with credits and refunds excluded.
# Each Cost Explorer API call costs $0.01, so run it at milestone ends, not in loops.
cost: ## Show project spend to date by service (one Cost Explorer call, $0.01)
	aws ce get-cost-and-usage \
	  --time-period Start=$(PROJECT_START),End=$$(date -u -v+1d +%Y-%m-%d) \
	  --granularity MONTHLY \
	  --metrics UnblendedCost \
	  --filter '{"Not":{"Dimensions":{"Key":"RECORD_TYPE","Values":["Credit","Refund"]}}}' \
	  --group-by Type=DIMENSION,Key=SERVICE \
	  --query 'ResultsByTime[].{Month:TimePeriod.Start,Services:Groups[?to_number(Metrics.UnblendedCost.Amount) > `0.001`].[Keys[0],Metrics.UnblendedCost.Amount]}' \
	  --output json
