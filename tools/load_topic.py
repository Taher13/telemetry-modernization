#!/usr/bin/env python3
"""Produce data/recorded/vehicle.telemetry.raw.jsonl into Kafka (key = VIN)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.kafka_util import RAW_TOPIC, RECORDED, bootstrap, load_recorded, wait_for_broker  # noqa: E402

if __name__ == "__main__":
    wait_for_broker()
    n = load_recorded(RECORDED, RAW_TOPIC)
    print(f"loaded {n} records into {RAW_TOPIC} at {bootstrap()}")
