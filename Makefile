# Single entry point for the demo. `make help` lists the targets.
SHELL := /bin/bash
.DEFAULT_GOAL := help
JOB ?= ota-status
PY := .venv/bin/python
SBT ?= sbt -batch -Dsbt.log.noformat=true
CARGO ?= cargo
PORTED = $(wildcard telemetry-rs/jobs/$(JOB)/Cargo.toml)

.PHONY: help env venv up down data data-check load spark-build spark-test rust-build rust-test rust-lint rust-it \
        py-test build test lint parity crash-test privacy demo-check helm-lint clean

help: ## list targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

.env:
	cp .env.example .env

env: .env

venv: .venv/.installed
.venv/.installed: tools/requirements.txt
	python3.11 -m venv .venv
	.venv/bin/pip install -q -r tools/requirements.txt
	touch $@

up: ## start a single-node Redpanda broker (Kafka API on localhost:19092)
	docker compose up -d --wait

down: ## stop the broker and delete its data
	docker compose down -v --remove-orphans

data: venv ## regenerate data/recorded/ from the fixed seed (deterministic)
	$(PY) tools/gen_data.py

data-check: venv ## fail if the committed recording differs from what the generator produces
	$(PY) tools/gen_data.py
	git diff --exit-code --stat -- data/recorded

load: venv .env up ## produce the recorded topic into vehicle.telemetry.raw
	$(PY) -m tools.load

spark-build: ## compile the Spark jobs and write target/classpath.txt
	cd telemetry-spark && $(SBT) writeClasspath

spark-test: ## Scala unit tests
	cd telemetry-spark && $(SBT) test

rust-build: ## build the Rust workspace (release)
	cd telemetry-rs && $(CARGO) build --release --locked

rust-test: ## Rust unit tests
	cd telemetry-rs && $(CARGO) test --release --locked

rust-lint: ## rustfmt + clippy
	cd telemetry-rs && $(CARGO) fmt --check && $(CARGO) clippy --release --locked --all-targets -- -D warnings

rust-it: up ## Rust integration tests against the broker
	cd telemetry-rs && $(CARGO) test --release --locked -- --ignored

py-test: venv ## harness unit tests
	$(PY) -m unittest discover -s tools/tests -t .

build: spark-build rust-build ## build everything
test: spark-test rust-test py-test ## all unit tests
lint: rust-lint helm-lint ## all linters

parity: venv .env ## replay parity Spark vs Rust: reports/$(JOB)/PARITY_REPORT.md
	$(if $(PORTED),@$(MAKE) --no-print-directory build)
	$(PY) -m tools.parity --job $(JOB)

crash-test: venv .env ## kill -9 the Rust job with open transactions: reports/$(JOB)/CRASH_TEST.md
	$(if $(PORTED),@$(MAKE) --no-print-directory rust-build)
	$(PY) -m tools.crash_test --job $(JOB)

privacy: venv .env ## privacy manifest diff + output scan: reports/$(JOB)/PRIVACY_DIFF.md
	$(PY) -m tools.privacy --job $(JOB)

demo-check: venv .env ## parity + crash test + privacy: reports/$(JOB)/EVIDENCE.md
	$(if $(PORTED),@$(MAKE) --no-print-directory build)
	$(PY) -m tools.demo_check --job $(JOB)

helm-lint: ## lint the rollout chart with default and shadow values
	helm lint deploy/helm/telemetry-job
	helm lint deploy/helm/telemetry-job -f deploy/helm/telemetry-job/values-shadow.yaml

clean: down ## remove build outputs, reports and run artefacts
	rm -rf reports .run telemetry-spark/target telemetry-rs/target
