#!/usr/bin/env python3
"""Deterministic synthetic telemetry generator.

Writes the "recorded" raw topic (one JSON value per line, in arrival order)
plus a manifest describing every deliberately injected edge case.

All data is synthetic: VINs use the made-up WMI "ZZZ", coordinates are random
points in an arbitrary box. Nothing here describes a real vehicle or person.

Edge cases (see README, "Known limitations"):
  * out-of-order events: delivered 20-100 s after later events
  * exact duplicates: the same bytes delivered twice (same vin + seq)
  * late events: delivered >= 35 min after their event time, so they are at
    least 30 min behind the max event time seen so far
  * no event is between 2 and 30 minutes late. In particular nothing falls in
    the 8-12 minute zone around the 10 minute watermark, where Spark's result
    depends on micro-batch boundaries
  * a final sentinel event (VIN ZZZ00000000000000, event_ts in 2100) that
    pushes every watermark past every window and session timeout
"""
from __future__ import annotations

import argparse
import hashlib
import json
import random
import sys
from pathlib import Path

SEED = 20260105
NUM_VINS = 200
T0_MS = 1767592800000  # 2026-01-05T06:00:00Z
DURATION_MS = 6 * 3600 * 1000
SENTINEL_VIN = "ZZZ00000000000000"
SENTINEL_EVENT_TS = 4102444800000  # 2100-01-01T00:00:00Z

MINUTE = 60_000
OUT_OF_ORDER_RATE = 0.015
DUPLICATE_RATE = 0.008
LATE_RATE = 0.003
MAX_ON_TIME_LATENESS_MS = 2 * MINUTE
MIN_LATE_LATENESS_MS = 30 * MINUTE

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = ROOT / "data" / "recorded" / "vehicle.telemetry.raw.jsonl"
DEFAULT_MANIFEST = ROOT / "data" / "recorded" / "manifest.json"
DTC_LOOKUP = ROOT / "telemetry-spark" / "src" / "main" / "resources" / "dtc_codes.csv"

VIN_CHARS = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
VIN_TRANSLIT = {**{str(d): d for d in range(10)},
                **dict(zip("ABCDEFGH", range(1, 9))), **dict(zip("JKLMN", range(1, 6))),
                "P": 7, "R": 9, **dict(zip("STUVWXYZ", range(2, 10)))}
VIN_WEIGHTS = [8, 7, 6, 5, 4, 3, 2, 10, 0, 9, 8, 7, 6, 5, 4, 3, 2]
UNKNOWN_DTC_CODES = ["P1Z99", "U3F00", "B2ZZ1"]


def make_vin(rng: random.Random) -> str:
    body = "ZZZ" + "".join(rng.choice(VIN_CHARS) for _ in range(14))
    total = sum(VIN_TRANSLIT[c] * w for c, w in zip(body, VIN_WEIGHTS))
    check = total % 11
    vin = body[:8] + ("X" if check == 10 else str(check)) + body[9:]
    assert len(vin) == 17
    return vin


def load_known_dtc_codes() -> list[str]:
    lines = DTC_LOOKUP.read_text().splitlines()[1:]
    return [line.split(",")[0] for line in lines if line.strip()]


def vehicle_events(rng: random.Random, vin: str, dtc_codes: list[str]) -> list[dict]:
    events: list[dict] = []
    end = T0_MS + DURATION_MS

    # Charging sessions first, so battery SoC can follow them.
    sessions = []
    for _ in range(rng.choices([0, 1, 2], weights=[3, 5, 2])[0]):
        start = T0_MS + rng.randint(10 * MINUTE, DURATION_MS - 100 * MINUTE)
        if any(abs(start - s[0]) < 110 * MINUTE for s in sessions):
            continue
        length = rng.randint(20, 90) * MINUTE
        has_stop = rng.random() > 0.1  # 10% never send "stop" -> session times out
        sessions.append((start, length, has_stop))
    for start, length, has_stop in sessions:
        lat = round(rng.uniform(37.2, 37.9), 6)
        lon = round(rng.uniform(-122.5, -121.8), 6)
        kwh = 0.0
        t = start
        events.append(dict(type="charging", event_ts=t, state="start", kwh=0.0, lat=lat, lon=lon))
        while t + 3 * MINUTE < start + length:
            t += 3 * MINUTE + rng.randint(-5000, 5000)
            kwh = round(kwh + rng.uniform(1.5, 3.5), 2)
            events.append(dict(type="charging", event_ts=t, state="progress", kwh=kwh, lat=lat, lon=lon))
        if has_stop:
            t = start + length
            kwh = round(kwh + rng.uniform(0.1, 1.0), 2)
            events.append(dict(type="charging", event_ts=t, state="stop", kwh=kwh, lat=lat, lon=lon))

    def charging_at(ts: int) -> bool:
        return any(s <= ts <= s + length for s, length, _ in sessions)

    # Battery telemetry roughly every 100 s.
    soc = rng.uniform(35, 95)
    base_temp = rng.uniform(18, 30)
    t = T0_MS + rng.randint(0, 100_000)
    while t < end:
        soc = min(100.0, soc + rng.uniform(0.4, 0.9)) if charging_at(t) else max(3.0, soc - rng.uniform(0.0, 0.25))
        tmin = base_temp + rng.uniform(-2, 2)
        tmax = tmin + rng.uniform(0.5, 6)
        events.append(dict(type="battery", event_ts=t, soc_pct=round(soc, 1),
                           cell_temp_min_c=round(tmin, 1), cell_temp_max_c=round(tmax, 1),
                           pack_voltage_v=round(330 + soc * 0.7 + rng.uniform(-3, 3), 1)))
        t += 100_000 + rng.randint(-10_000, 10_000)

    # Diagnostic trouble codes.
    for _ in range(rng.choices([0, 1, 2, 3, 4, 5], weights=[3, 4, 4, 3, 1, 1])[0]):
        n = rng.choices([1, 2, 3], weights=[6, 3, 1])[0]
        codes = [rng.choice(UNKNOWN_DTC_CODES) if rng.random() < 0.05 else rng.choice(dtc_codes) for _ in range(n)]
        events.append(dict(type="dtc", event_ts=T0_MS + rng.randint(0, DURATION_MS - MINUTE), codes=codes))

    # OTA campaigns.
    for campaign_id, sw_version, p in (("CMP-2026-01-A", "2026.1.3", 0.7), ("CMP-2026-01-B", "2026.1.4-hotfix", 0.35)):
        if rng.random() > p:
            continue
        t = T0_MS + rng.randint(0, DURATION_MS - 90 * MINUTE)
        steps = ["downloading"] * rng.randint(2, 5) + ["installing"] * rng.randint(1, 2)
        steps.append("success" if rng.random() < 0.85 else "failed")
        for status in steps:
            t += rng.randint(2, 15) * MINUTE + rng.randint(0, 59_999)
            # ~3% of updates arrive before the head unit reports its version.
            version = None if rng.random() < 0.03 else sw_version
            events.append(dict(type="ota", event_ts=t, campaign_id=campaign_id, status=status, sw_version=version))

    events = [e for e in events if e["event_ts"] < end]
    events.sort(key=lambda e: (e["event_ts"], e["type"]))
    for seq, e in enumerate(events, start=1):
        e["vin"] = vin
        e["seq"] = seq
    return events


FIELD_ORDER = {
    "battery": ["soc_pct", "cell_temp_min_c", "cell_temp_max_c", "pack_voltage_v"],
    "charging": ["state", "kwh", "lat", "lon"],
    "dtc": ["codes"],
    "ota": ["campaign_id", "status", "sw_version"],
}


def encode(e: dict) -> str:
    ordered = {k: e[k] for k in ("vin", "seq", "event_ts", "ingest_ts", "type")}
    for k in FIELD_ORDER[e["type"]]:
        ordered[k] = e[k]
    return json.dumps(ordered, separators=(",", ":"))


def generate() -> tuple[list[str], dict]:
    rng = random.Random(SEED)
    dtc_codes = load_known_dtc_codes()
    vins: list[str] = []
    while len(vins) < NUM_VINS:
        v = make_vin(rng)
        if v not in vins and v != SENTINEL_VIN:
            vins.append(v)

    events = [e for vin in vins for e in vehicle_events(rng, vin, dtc_codes)]

    deliveries = []  # (arrival_ts, tiebreak, event, kind)
    edge = {"out_of_order": [], "duplicate": [], "late": []}
    for e in events:
        r = rng.random()
        late_delay = rng.randint(35 * MINUTE, 60 * MINUTE)
        if r < LATE_RATE and e["event_ts"] + late_delay < T0_MS + DURATION_MS - 5 * MINUTE:
            # Only inject late arrivals while newer traffic is still flowing.
            kind, delay = "late", late_delay
        elif r < LATE_RATE + OUT_OF_ORDER_RATE:
            kind, delay = "out_of_order", rng.randint(20_000, 100_000)
        else:
            kind, delay = None, rng.randint(200, 3000)
        e["ingest_ts"] = e["event_ts"] + delay
        deliveries.append((e["ingest_ts"], len(deliveries), e, kind))
        if kind is None and r > 1 - DUPLICATE_RATE:
            # Redelivery of the exact same bytes a little later.
            deliveries.append((e["ingest_ts"] + rng.randint(1000, 30_000), len(deliveries), e, "duplicate"))

    deliveries.sort(key=lambda d: (d[0], d[1]))
    last_arrival = deliveries[-1][0]
    sentinel = dict(vin=SENTINEL_VIN, seq=1, event_ts=SENTINEL_EVENT_TS, ingest_ts=last_arrival + 1000, type="battery",
                    soc_pct=50.0, cell_temp_min_c=20.0, cell_temp_max_c=20.0, pack_voltage_v=365.0)

    lines: list[str] = []
    max_seen = 0
    lateness_buckets = {"0-2min": 0, "2-8min": 0, "8-12min": 0, "12-30min": 0, ">=30min": 0}
    per_vin_max_seq: dict[str, int] = {}
    seq_out_of_order = 0
    for _, _, e, kind in deliveries:
        lateness = max(0, max_seen - e["event_ts"])
        bucket = ("0-2min" if lateness <= 2 * MINUTE else "2-8min" if lateness < 8 * MINUTE else
                  "8-12min" if lateness <= 12 * MINUTE else "12-30min" if lateness < 30 * MINUTE else ">=30min")
        lateness_buckets[bucket] += 1
        if kind == "late":
            assert lateness >= MIN_LATE_LATENESS_MS, (e, lateness)
        else:
            assert lateness <= MAX_ON_TIME_LATENESS_MS, (e, kind, lateness)
        if kind != "duplicate" and e["seq"] < per_vin_max_seq.get(e["vin"], 0):
            seq_out_of_order += 1
        per_vin_max_seq[e["vin"]] = max(per_vin_max_seq.get(e["vin"], 0), e["seq"])
        max_seen = max(max_seen, e["event_ts"])
        if kind:
            edge[kind].append({"vin": e["vin"], "seq": e["seq"], "type": e["type"], "event_ts": e["event_ts"],
                               "lateness_ms": lateness})
        lines.append(encode(e))
    lines.append(encode(sentinel))

    by_type: dict[str, int] = {}
    for e in events:
        by_type[e["type"]] = by_type.get(e["type"], 0) + 1
    manifest = {
        "seed": SEED,
        "generator": "tools/gen_data.py",
        "topic": "vehicle.telemetry.raw",
        "records": len(lines),
        "unique_events": len(events),
        "vins": len(vins),
        "simulated_start_ms": T0_MS,
        "simulated_duration_ms": DURATION_MS,
        "events_by_type": dict(sorted(by_type.items())),
        "counts": {
            "out_of_order": len(edge["out_of_order"]),
            "out_of_order_seq_regressions": seq_out_of_order,
            "duplicate": len(edge["duplicate"]),
            "late": len(edge["late"]),
            "ambiguous_8_to_12_min_late": lateness_buckets["8-12min"],
            "sentinel": 1,
        },
        "lateness_buckets": lateness_buckets,
        "rules": {
            "max_on_time_lateness_ms": MAX_ON_TIME_LATENESS_MS,
            "min_late_lateness_ms": MIN_LATE_LATENESS_MS,
            "lateness_definition": "max event_ts seen earlier in the topic minus this event's event_ts",
        },
        "sentinel": {"vin": SENTINEL_VIN, "event_ts": SENTINEL_EVENT_TS, "type": "battery"},
        "edge_cases": edge,
    }
    assert lateness_buckets["8-12min"] == 0
    return lines, manifest


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    ap.add_argument("--check", action="store_true", help="verify the committed files match a fresh generation")
    args = ap.parse_args()

    lines, manifest = generate()
    data = "\n".join(lines) + "\n"
    manifest["sha256"] = hashlib.sha256(data.encode()).hexdigest()
    manifest_text = json.dumps(manifest, indent=2) + "\n"
    if args.check:
        ok = args.out.read_text() == data and args.manifest.read_text() == manifest_text
        print("recorded data matches generator" if ok else "recorded data is STALE: run `make data`")
        return 0 if ok else 1
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(data)
    args.manifest.write_text(manifest_text)
    print(f"wrote {len(lines)} records to {args.out.relative_to(ROOT)}; counts={manifest['counts']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
