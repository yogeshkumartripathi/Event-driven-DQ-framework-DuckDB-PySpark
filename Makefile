PY ?= python
CLI = $(PY) -m dq_framework.cli
.DEFAULT_GOAL := help

help:  ## list targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-18s\033[0m %s\n",$$1,$$2}'

setup:  ## create .venv and install everything (needs Python 3.10+, Java 17+ for Spark)
	$(PY) -m venv .venv && . .venv/bin/activate && pip install -U pip && pip install -e ".[dev]" cfn-lint

data:  ## generate sample files + events (5 MB "large" file)
	$(PY) scripts/generate_test_data.py

data-large:  ## generate a real 120 MB file to cross the default 100 MB threshold
	$(PY) scripts/generate_test_data.py --large-mb 120

test:  ## run the full test suite (Spark tests auto-skip without Java)
	$(PY) -m pytest -q

test-fast:  ## tests without Spark
	$(PY) -m pytest -q -m "not spark"

lint-infra:  ## validate the SAM/CloudFormation template
	cfn-lint infra/template.yaml

# ---- demo scenarios (each feeds a real event shape into lambda_handler) ----
run-valid:  ## EventBridge S3 event, clean customers file -> PASSED (DuckDB)
	$(CLI) --event events/eventbridge_customers_valid.json

run-bad:  ## EventBridge S3 event, broken customers file -> FAILED + quarantine
	-$(CLI) --event events/eventbridge_customers_bad.json

run-sns:  ## SNS-wrapped S3 notification, broken orders file -> FAILED
	-$(CLI) --event events/sns_orders_bad.json

run-sns-valid:  ## SNS custom "file landed" message -> PASSED
	$(CLI) --event events/sns_orders_valid.json

run-parquet:  ## custom EventBridge event for a Parquet file -> PASSED, custom output prefix
	$(CLI) --event events/eventbridge_custom_transactions.json

run-batch:  ## SQS batch with two files
	$(CLI) --event events/sqs_batch_two_files.json

run-large:  ## large file -> PySpark (threshold lowered to 1 MB so the 5 MB sample qualifies)
	$(CLI) --event events/eventbridge_orders_large.json --threshold-mb 1

run-large-real:  ## after `make data-large`: 120 MB file vs the real 100 MB threshold
	$(CLI) --event events/eventbridge_orders_large.json

run-fallback:  ## Spark "down" -> automatic fallback to pandas
	DQ_SIMULATE_ENGINE_FAILURE=spark $(CLI) --event events/eventbridge_orders_large.json --threshold-mb 1

run-unknown:  ## file with no matching contract -> ERROR, file left in place
	-$(CLI) --event events/eventbridge_unknown_source.json

demo: data run-valid run-bad run-sns run-parquet run-large run-fallback run-unknown  ## run every scenario

clean:  ## remove generated data and outputs
	rm -rf local_s3 .dq_work spark-warehouse metastore_db derby.log .pytest_cache

.PHONY: help setup data data-large test test-fast lint-infra run-valid run-bad run-sns run-sns-valid \
        run-parquet run-batch run-large run-large-real run-fallback run-unknown demo clean
