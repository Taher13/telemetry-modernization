#!/usr/bin/env python3
"""Deterministic synthetic telemetry generator.

Writes data/recorded/vehicle.telemetry.raw.jsonl (one Kafka record value per line,
in arrival order; the Kafka key is the `vin` field) and data/recorded/manifest.json.

Everything is fictional: VINs use the made-up WMI "ZZZ", coordinates are random
points in a made-up box, campaigns and DTC mappings are invented.

Edge cases are injected on purpose and counted in the manifest:
  * out-of-order events: arrive 20-110 s after they happened, i.e. after later
    events of the same VIN, but never more than 2 minutes behind the stream;
  * exact duplicates: an identical copy of an event re-delivered 1-30 s later;
  * late events: arrive 35-90 minutes after they happened and are verified to be
    at least 30 minutes behind the max event time already seen;
  * no event is between 2 and 30 minutes behind the max event time seen, so in
    particular nothing lands in the 8-12 minute zone around Spark's 10-minute
    watermark, where Spark's per-micro-batch watermark makes drops
    non-deterministic;
  * a final sentinel event (VIN ZZZ00000000000000, event_ts 30 days in the future)
    so every event-time window and session timeout closes.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import random
from pathlib import Path

VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"  # no I, O, Q
SENTINEL_VIN = "ZZZ00000000000000"
T0 = 1_768_435_200_000  # 2026-01-15T00:00:00Z, ms
SIM_MS = 6 * 3600 * 1000
MIN = 60_000

DTC_CODES = [
    "P0A80", "P0A7F", "P0AFA", "P0A1F", "P0AA6", "P0C78", "P1A10", "P0D27",
    "U0100", "U0111", "U0293", "B1342", "B2AAA", "C0035", "C0040", "P0562",
    "P0B24", "P0E00",  # last two are deliberately missing from the lookup CSV
]
CAMPAIGNS = ["CMP-2026-001", "CMP-2026-002", "CMP-2026-003"]
LAT_BOX = (46.90, 47.30)
LON_BOX = (7.80, 8.60)


def make_vin(rng: random.Random) -> str:
    return "ZZZ" + "".join(rng.choice(VIN_ALPHABET) for _ in range(14))


def vehicle_events(rng: random.Random, vin: str) -> list[dict]:
    """Events of one vehicle in event-time order, with seq assigned 1..n."""
    events: list[dict] = []
    t = T0 + rng.randint(0, 90_000)
    soc = rng.uniform(25, 95)
    home = (rng.uniform(*LAT_BOX), rng.uniform(*LON_BOX))
    charging: dict | None = None
    ota_queue: list[tuple[str, str, str]] = []
    campaigns = rng.sample(CAMPAIGNS, k=rng.choice([0, 1, 1, 2]))
    campaign_starts = sorted(T0 + rng.randint(0, SIM_MS - 60 * MIN) for _ in campaigns)
    last_charge_end = T0 - 60 * MIN
    while t < T0 + SIM_MS:
        if campaigns and t >= campaign_starts[0] and not ota_queue:
            cid = campaigns.pop(0)
            campaign_starts.pop(0)
            sw = f"{rng.randint(4, 6)}.{rng.randint(0, 9)}.{rng.randint(0, 30)}"
            steps = [(cid, "downloading", sw)] * rng.randint(2, 5) + [(cid, "installing", sw)] * rng.randint(1, 2)
            steps.append((cid, "success" if rng.random() < 0.85 else "failed", sw))
            ota_queue = steps
        base = {"vin": vin, "seq": 0, "event_ts": t, "ingest_ts": 0}
        r = rng.random()
        if charging is not None:
            charging["n"] += 1
            if charging["n"] >= charging["len"]:
                ev = {**base, "type": "charging", "state": "stop", "kwh": round(charging["kwh"], 3), **charging["loc"]}
                charging = None
                last_charge_end = t
            else:
                charging["kwh"] += rng.uniform(0.8, 2.5)
                soc = min(100.0, soc + rng.uniform(1.0, 3.0))
                ev = {**base, "type": "charging", "state": "progress", "kwh": round(charging["kwh"], 3), **charging["loc"]}
            events.append(ev)
        elif ota_queue and r < 0.35:
            cid, status, sw = ota_queue.pop(0)
            events.append({**base, "type": "ota", "campaign_id": cid, "status": status, "sw_version": sw})
        elif r < 0.04 and t - last_charge_end > 45 * MIN and soc < 80:
            lat = home[0] + rng.uniform(-0.02, 0.02) if rng.random() < 0.7 else rng.uniform(*LAT_BOX)
            lon = home[1] + rng.uniform(-0.02, 0.02) if rng.random() < 0.7 else rng.uniform(*LON_BOX)
            loc = {"lat": round(lat, 6), "lon": round(lon, 6)}
            # ~10% of sessions never send "stop" and must be closed by the 30-minute timeout.
            length = rng.randint(6, 25) if rng.random() > 0.10 else 10_000
            charging = {"n": 0, "len": length, "kwh": 0.0, "loc": loc}
            events.append({**base, "type": "charging", "state": "start", "kwh": 0.0, **loc})
        elif r < 0.08:
            codes = sorted(rng.sample(DTC_CODES, k=rng.choice([1, 1, 1, 2, 3])))
            events.append({**base, "type": "dtc", "codes": codes})
        else:
            soc = max(3.0, soc - rng.uniform(0.0, 0.6))
            tmin = rng.uniform(18, 32)
            events.append({
                **base, "type": "battery",
                "soc_pct": round(soc, 1),
                "cell_temp_min_c": round(tmin, 1),
                "cell_temp_max_c": round(tmin + rng.uniform(0.5, 6.0), 1),
                "pack_voltage_v": round(330 + soc * 0.9 + rng.uniform(-2, 2), 1),
            })
        if charging is not None and charging["len"] == 10_000 and charging["n"] > rng.randint(4, 12):
            charging = None  # vehicle went silent mid-session: no "stop" ever arrives
            last_charge_end = t
            t += 40 * MIN  # silence long enough for the 30-minute timeout
            continue
        t += rng.randint(60_000, 110_000)
    for i, ev in enumerate(events, start=1):
        ev["seq"] = i
    return events


def generate(seed: int) -> tuple[list[dict], dict]:
    rng = random.Random(seed)
    vins: list[str] = []
    while len(vins) < 200:
        v = make_vin(rng)
        if v not in vins and v != SENTINEL_VIN:
            vins.append(v)

    # (arrival_ms, tiebreak, event, category)
    arrivals: list[tuple[int, int, dict, str]] = []
    tiebreak = 0
    for vin in vins:
        for ev in vehicle_events(rng, vin):
            r = rng.random()
            # Late arrivals must land while the stream is still busy, so "max event
            # time seen" is close to wall-clock arrival and the lateness is unambiguous.
            if r < 0.006 and ev["event_ts"] < T0 + SIM_MS - 100 * MIN:
                category, delay = "late", rng.randint(35 * MIN, 90 * MIN)
            elif r < 0.026:
                category, delay = "out_of_order", rng.randint(20_000, 110_000)
            else:
                category, delay = "normal", rng.randint(200, 3_000)
            ev["ingest_ts"] = ev["event_ts"] + delay
            tiebreak += 1
            arrivals.append((ev["ingest_ts"], tiebreak, ev, category))
            if category == "normal" and rng.random() < 0.015:
                tiebreak += 1
                arrivals.append((ev["ingest_ts"] + rng.randint(1_000, 30_000), tiebreak, dict(ev), "duplicate"))
    arrivals.sort(key=lambda a: (a[0], a[1]))

    # Classify by what a stream processor actually observes.
    max_seen = 0
    last_seq: dict[str, int] = {}
    buckets = {"in_order": 0, "behind_le_2min": 0, "behind_2_to_30min": 0, "behind_ge_30min": 0}
    ambiguous_8_12 = 0
    edge = {"out_of_order": [], "duplicates": [], "late": []}
    for _, _, ev, cat in arrivals:
        behind = max_seen - ev["event_ts"]
        if behind <= 0:
            buckets["in_order"] += 1
        elif behind <= 2 * MIN:
            buckets["behind_le_2min"] += 1
        elif behind < 30 * MIN:
            buckets["behind_2_to_30min"] += 1
        else:
            buckets["behind_ge_30min"] += 1
        if 8 * MIN <= behind <= 12 * MIN:
            ambiguous_8_12 += 1
        ref = {"vin": ev["vin"], "seq": ev["seq"], "type": ev["type"]}
        if cat == "late":
            assert behind >= 30 * MIN, f"late event only {behind} ms behind: {ev}"
            edge["late"].append(ref)
        elif cat == "duplicate":
            edge["duplicates"].append(ref)
        elif ev["seq"] < last_seq.get(ev["vin"], 0):
            edge["out_of_order"].append(ref)
        last_seq[ev["vin"]] = max(last_seq.get(ev["vin"], 0), ev["seq"])
        max_seen = max(max_seen, ev["event_ts"])
    assert ambiguous_8_12 == 0 and buckets["behind_2_to_30min"] == 0, buckets

    events = [a[2] for a in arrivals]
    end = max(e["ingest_ts"] for e in events)
    sentinel = {
        "vin": SENTINEL_VIN, "seq": 1, "event_ts": T0 + 30 * 24 * 3600 * 1000, "ingest_ts": end + 1_000,
        "type": "battery", "soc_pct": 0.0, "cell_temp_min_c": 0.0, "cell_temp_max_c": 0.0, "pack_voltage_v": 0.0,
    }
    events.append(sentinel)

    by_type: dict[str, int] = {}
    for e in events[:-1]:
        by_type[e["type"]] = by_type.get(e["type"], 0) + 1
    manifest = {
        "description": "Fictional, synthetic vehicle telemetry. Not real data.",
        "seed": seed,
        "topic": "vehicle.telemetry.raw",
        "vin_count": len(vins),
        "total_events": len(events),
        "events_excluding_sentinel": len(events) - 1,
        "events_by_type": dict(sorted(by_type.items())),
        "simulated_start_ms": T0,
        "simulated_duration_ms": SIM_MS,
        "sentinel": {"vin": SENTINEL_VIN, "event_ts": sentinel["event_ts"], "type": sentinel["type"]},
        "edge_case_counts": {k: len(v) for k, v in edge.items()},
        "lateness_vs_max_event_time_seen": buckets,
        "ambiguous_zone_8_to_12_min_events": ambiguous_8_12,
        "edge_cases": edge,
    }
    return events, manifest


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", type=int, default=20260115)
    p.add_argument("--out-dir", default=str(Path(__file__).resolve().parent.parent / "data" / "recorded"))
    args = p.parse_args()
    events, manifest = generate(args.seed)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    body = "".join(json.dumps(e, separators=(",", ":")) + "\n" for e in events)
    (out / "vehicle.telemetry.raw.jsonl").write_text(body)
    manifest["sha256"] = hashlib.sha256(body.encode()).hexdigest()
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps({k: manifest[k] for k in ("total_events", "events_by_type", "edge_case_counts",
                                               "lateness_vs_max_event_time_seen", "sha256")}, indent=2))


if __name__ == "__main__":
    main()
