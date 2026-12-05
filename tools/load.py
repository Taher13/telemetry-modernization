"""make load: produce data/recorded/vehicle.telemetry.raw.jsonl into the input topic (key = VIN), in file order."""
from tools.common import create_topics, input_topic, load_env, load_recorded, topic_message_count, wait_for_broker

if __name__ == "__main__":
    load_env()
    wait_for_broker()
    create_topics([])
    if topic_message_count(input_topic()):
        raise SystemExit(f"{input_topic()} is not empty: run `make down up` for a fresh broker first")
    n = load_recorded()
    print(f"loaded {n} records into {input_topic()}")
