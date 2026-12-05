# Single entry point for building, testing and proving a Spark -> Rust port.
#   make help
SHELL := /bin/bash
.DEFAULT_GOAL := help

ENV_FILE := $(if $(wildcard .env),.env,.env.example)
include $(ENV_FILE)
export KAFKA_BOOTSTRAP VIN_HMAC_KEY

PY_BOOT ?= python3.11
VENV    := .venv
PY      := $(VENV)/bin/python
PY_DEPS := $(VENV)/.installed
SBT     ?= sbt
CARGO   ?= cargo
JOB     ?=
JOBS    := ota-status battery-health charging-sessions dtc-enrichment

# NO_BUILD=1 skips the build prerequisites of the evidence targets (CI passes prebuilt artifacts).
BUILD_SPARK := $(if $(NO_BUILD),,spark-build)
BUILD_RUST  := $(if $(NO_BUILD),,rust-build)

SPARK_BIN  := telemetry-spark/target/universal/stage/bin/telemetry-spark
SPARK_SRCS := $(shell find telemetry-spark/src telemetry-spark/project -type f 2>/dev/null) telemetry-spark/build.sbt

.PHONY: help
help: ## List targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'
	@echo "  JOB is one of: $(JOBS)"

$(PY_DEPS): requirements.txt
	$(PY_BOOT) -m venv $(VENV)
	$(PY) -m pip install -q --upgrade pip
	$(PY) -m pip install -q -r requirements.txt
	@touch $@

.PHONY: venv
venv: $(PY_DEPS) ## Create the Python 3.11 tooling venv

# ---- data and broker -------------------------------------------------------
.PHONY: data data-check broker-up broker-down load
data: $(PY_DEPS) ## Regenerate data/recorded/ (deterministic, seeded)
	$(PY) tools/gen_data.py

data-check: $(PY_DEPS) ## Verify data/recorded/ matches the generator byte for byte
	$(PY) tools/gen_data.py --check

broker-up: ## Start the local Kafka-compatible broker (Redpanda)
	docker compose up -d --wait redpanda

broker-down: ## Stop the broker and delete its data
	docker compose down -v

load: $(PY_DEPS) broker-up ## Load the recorded topic into the running broker
	$(PY) tools/load_topic.py

# ---- build and test --------------------------------------------------------
$(SPARK_BIN): $(SPARK_SRCS)
	cd telemetry-spark && $(SBT) -batch stage
	@touch $(SPARK_BIN)

.PHONY: build spark-build rust-build test spark-test rust-test rust-it lint helm-lint
build: spark-build rust-build ## Build the Spark distribution and the Rust jobs

spark-build: $(SPARK_BIN) ## Build telemetry-spark (sbt stage)

rust-build: ## Build telemetry-rs in release mode
	cd telemetry-rs && $(CARGO) build --release --locked

test: spark-test rust-test ## Unit tests (Spark and Rust)

spark-test: ## Spark unit tests
	cd telemetry-spark && $(SBT) -batch test

rust-test: ## Rust unit tests
	cd telemetry-rs && $(CARGO) test --locked

rust-it: broker-up ## Rust integration tests against the local broker
	cd telemetry-rs && $(CARGO) test --locked -- --ignored

lint: ## cargo fmt + clippy
	cd telemetry-rs && $(CARGO) fmt --check && $(CARGO) clippy --all-targets --locked -- -D warnings

helm-lint: ## Lint the rollout chart (default and shadow values)
	helm lint deploy/helm/telemetry-job
	helm lint deploy/helm/telemetry-job -f deploy/helm/telemetry-job/values-shadow.yaml

# ---- evidence --------------------------------------------------------------
.PHONY: require-job parity spark-baseline crash-test privacy demo-check
require-job:
	@if [ -z "$(filter $(JOB),$(JOBS))" ] || [ -z "$(JOB)" ]; then \
	  echo "JOB must be one of: $(JOBS)" >&2; exit 2; fi
	@if [ "$(SKIP_RUST_CHECK)" != 1 ] && [ ! -f telemetry-rs/jobs/$(JOB)/Cargo.toml ]; then \
	  mkdir -p reports/$(JOB); \
	  echo "Rust job not ported yet: $(JOB) has no crate at telemetry-rs/jobs/$(JOB)/" >&2; \
	  printf '# %s: %s\n\n**FAIL: Rust job not ported yet** (no crate at telemetry-rs/jobs/%s/)\n' \
	    "$(MAKECMDGOALS)" "$(JOB)" "$(JOB)" > reports/$(JOB)/NOT_PORTED.md; \
	  exit 2; fi

parity: require-job $(PY_DEPS) broker-up $(BUILD_SPARK) $(BUILD_RUST) ## Replay parity Spark vs Rust -> reports/$(JOB)/PARITY_REPORT.md
	$(PY) tools/parity/run.py $(JOB)

spark-baseline: SKIP_RUST_CHECK=1
spark-baseline: require-job $(PY_DEPS) broker-up $(BUILD_SPARK) ## Run only the Spark job on the recorded topic (while porting)
	$(PY) tools/parity/run.py $(JOB) --spark-only

crash-test: require-job $(PY_DEPS) broker-up $(BUILD_RUST) ## kill -9 the Rust job mid-transaction -> reports/$(JOB)/CRASH_TEST.md
	$(PY) tools/crash_test/run.py $(JOB)

privacy: require-job $(PY_DEPS) ## Privacy manifest diff + output scan -> reports/$(JOB)/PRIVACY_DIFF.md
	$(PY) tools/privacy/run.py $(JOB)

demo-check: require-job $(PY_DEPS) broker-up $(BUILD_SPARK) $(BUILD_RUST) ## parity + crash-test + privacy -> reports/$(JOB)/EVIDENCE.md
	$(PY) tools/demo_check.py $(JOB)

.PHONY: clean
clean: ## Remove build outputs, reports and scratch files
	rm -rf work reports/*/ telemetry-spark/target telemetry-rs/target
