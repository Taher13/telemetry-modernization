# Proof recording

A 2 to 3 minute screen recording, made after `make demo-check JOB=<job>` passes, that shows a non-specialist
audience how a Spark-to-Rust port is proven correct. Every port PR attaches one (see step 8 of
`.agents/skills/port-spark-job/SKILL.md`). Everything on screen must be a real run: if a step fails, stop,
fix it as a normal code change and record again. Never edit outputs or re-stage a step for the video.

The examples below use `ota-status`. For another job, replace the job name and its output topic
(`Job.output_topic` in `tools/common.py`).

## Setup (not recorded)

```bash
make build                                   # sbt + cargo, so nothing compiles on camera
make down
docker compose --profile ui up -d --wait     # broker + kafbat Kafka UI on http://127.0.0.1:8080
rm -rf reports/ota-status                    # the reports shown must come from the recorded run
```

- Browser: open http://127.0.0.1:8080 and zoom until topic names and message text are readable at 1024x768.
- One terminal window in the repo root, font at least 16pt, light text on a dark background.
- Open the reports as `file:///<repo>/reports/<job>/<REPORT>.md` in the browser, zoomed to 150%.

The `kafka-ui` service is in the `ui` profile, so `make up` and the harness never start it. The harness's
`docker compose down -v` removes only the broker; the UI keeps running and reconnects when the broker is back.

## What to record, in order

Each step gets an annotation with the text shown.

1. **"Raw events arrive: full VIN, precise location"**. In the terminal, run `make load`. In the UI, open
   `vehicle.telemetry.raw` (refresh the topic list; the load takes about a second, 50,190 messages). On the
   Messages tab, search `"lat"` and open a message: the key and `vin` are a raw VIN, and `lat`/`lon` have 6
   decimals.
2. **"Rust job writes results; VIN coded, location rounded"** (or "no location written" if the job writes none). Create the output topic and start the Rust job:

   ```bash
   docker exec telemetry-redpanda rpk topic create ota.status.v1 -p 4
   set -a; . ./.env; set +a; ./telemetry-rs/target/release/ota-status --until-drained
   ```

   In the UI, open `ota.status.v1` and one message: `vin_id` is a 32-hex HMAC, not the VIN. Describe the
   location accurately for the job. `ota-status` and `dtc-enrichment` write no location. `charging-sessions`
   writes only a 5-character `geohash5`. `battery-health` writes no location.
3. **"Crash test: job killed 5 times mid-batch"**. Run `make crash-test JOB=ota-status` and keep the
   `kill N: SIGKILL ...` lines on screen. Then open `reports/ota-status/CRASH_TEST.md`: 0 duplicates, 0 missing.
4. **"Same input, same output as Spark"**. Run `make parity JOB=ota-status`. It resets the broker, replays the
   recording through Spark and Rust, and diffs the two. Open `reports/ota-status/PARITY_REPORT.md`: 0 differences. The report
   compares record contents only, not partition assignment, so don't claim "same partitions".
5. **"Privacy check: nothing new leaves the job"**. Run `make privacy JOB=ota-status` and open
   `reports/ota-status/PRIVACY_DIFF.md`: PASS.

Compress idle time only, and don't skip or speed up any harness step. Deliver the processed video, the raw
recording file and the exact commands that were run.
