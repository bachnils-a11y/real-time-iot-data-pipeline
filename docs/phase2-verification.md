# Phase 2 verification — local Mac, 1 December 2026

The seven selected work packages were implemented in the existing repository. The starting HEAD was `ac4dfca`; the earlier sink implementation had already been committed and the working tree/index were clean. No commit, push or IU submission is part of this verification. Measurements are from actual Docker Desktop containers on the user's Mac, not a cloud environment. Runtime details are in [phase2-environment.json](phase2-environment.json).

The main project's Kafka topic, database, checkpoints and volumes were retained. Main totals before and after the implementation were **7,005 events / 303 aggregate rows**; Kafka and the committed checkpoint agree at **2205 / 2283 / 2517**, with earliest offsets **0 / 0 / 0**. No artificial quality events or benchmark records were sent to that project. Only processing was recreated to adopt the code changes; Kafka and PostgreSQL were not restarted. See [the main snapshot](real-time-iot-data-pipeline-snapshot.json).

## 1. Automatic Kafka initialization — PASS

`kafka/init-topic.sh` runs as an unprofiled one-shot service. It uses `--if-not-exists`, validates three partitions and RF=1, and sets `retention.ms=86400000` without deleting or recreating a topic. It fails on an incompatible existing layout. Both producer and processing depend on `service_completed_successfully`; producer remains in the `simulation` profile. The helper uses only the Kafka network.

Executed on the main existing topic:

```sh
docker compose up -d kafka-init
docker compose run --rm --no-deps kafka-init
docker compose exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --entity-type topics --entity-name sensor-events --describe
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic sensor-events
```

Both initialization runs exited successfully. Describe confirmed three partitions, RF=1 and 86,400,000 ms retention. End offsets remained 2205 / 2283 / 2517. Fresh test projects created the same topic automatically; no manual topic creation was used. Compose isolation/dependency checks were run with `--profile simulation` so that the optional producer was included in the inspection.

## 2. Read-only SQL role — PASS

`database/init.sql` includes the shared idempotent `database/reader.sql` policy for fresh volumes. Existing volumes use an explicit migration. The existing installation was migrated repeatedly successfully (including after adding an object-ownership guard), with unchanged SQL totals:

```sh
python3 tests/phase2.py migrate-reader --project real-time-iot-data-pipeline --env-file .env
python3 tests/phase2.py permissions --project real-time-iot-data-pipeline --env-file .env
```

A real TCP `iot_reader` connection read all 7,005 main events. INSERT, UPDATE, DELETE, TRUNCATE, CREATE TABLE, temporary table, CREATE SCHEMA, CREATE ROLE and DROP TABLE were all denied. Administrative role flags were false. Fresh databases independently passed the same checks, including the final `init.sql` include arrangement in quality-verified and recovery. Each role has a separate local random password; no values appear in this report. [Main role evidence](real-time-iot-data-pipeline-permissions.json), [fresh role evidence](iot-phase2-quality-verified-permissions.json).

## 3. Data quality and watermark — PASS

```sh
python3 tests/phase2.py prepare --project iot-phase2-quality-verified
python3 tests/phase2.py permissions --project iot-phase2-quality-verified
python3 tests/phase2.py quality --project iot-phase2-quality-verified
```

The fresh project started at zero offsets and zero SQL rows. Its controlled timeline was historical, beginning at **2026-01-01T00:00:00Z**, and never entered the main or benchmark streams.

**28 delivered Kafka records = 20 invalid records + 1 watermark rejection + 7 accepted records.** SQL contained exactly seven events in five expected sensor/window aggregates. Spark observed all 28 inputs, committed offsets **2 / 2 / 24**, and reported exactly one `numRowsDroppedByWatermark`. Counts, known averages/minima/maxima, inclusive temperature boundaries -40/80 and humidity boundaries 0/100 were checked.

Invalid cases covered malformed JSON, each missing required field, unknown sensor, numeric event ID, blank ID, numeric strings, invalid timestamp, non-UTC and timezone-free timestamp, values just outside each range, null temperature and an array humidity value. The small processor fix adds explicit JSON type checks because Spark can coerce some source types into strings; it also requires explicit UTC and rejects corrupt records.

| Stage | Observed completed batch / watermark | Expected and observed result |
| --- | --- | --- |
| Initial controls at t=10 and t=40 seconds | Batch 2, watermark t=10 | 3 accepted events |
| Late t=25 and t=5 events | Batch 3, watermark t=10 | Both accepted; the t=5 event is older than the watermark but its window ends at t=60 and is still open; total 5 |
| Advance maximum event time to t=100 | Batch 5, watermark t=70 | Three old window states removed; SQL total 6 |
| Late t=20 and t=85 events | Batch 6, watermark t=70 | t=20 dropped because window end t=60 is closed; t=85 accepted; SQL total 7 |

Tests waited for actual committed offsets, SQL counts and observed watermark progress, rather than treating wall-clock sleep as evidence. [Detailed measurements](iot-phase2-quality-verified-quality.json).

The first project, `iot-phase2-quality`, was stopped after a test-harness output parsing error: first-run Docker build messages preceded the injection result JSON. This did not indicate a processor/data-quality failure. Parsing was fixed and the full test was repeated from an independently verified empty project, `iot-phase2-quality-verified`. The first project's volumes were retained as well.

## 4. Recovery — PASS

```sh
python3 tests/phase2.py prepare --project iot-phase2-recovery
python3 tests/phase2.py recovery --project iot-phase2-recovery
```

Starting from an empty project, ten marked baseline events were processed. Spark was then stopped. During that outage **250 additional events were broker-confirmed, with zero failed/pending events**. Kafka advanced from 10 to 260 records while SQL remained at 10. Spark resumed its original checkpoint and SQL reached exactly 260, matching committed offsets **0 / 0 / 260**. Checkpoint commit advanced from batch **2 to 4** and the persistent query ID remained unchanged.

A second Spark restart preserved the count. One additional marked event proved that the restarted query could make new progress: final Kafka/SQL/Spark count **261**, two aggregate rows, commit batch **6**, committed offsets **0 / 0 / 261**. No double counting occurred. Spark has `restart: unless-stopped`; database errors fail/roll back a batch instead of silently acknowledging it. [Detailed measurements](iot-phase2-recovery-recovery.json).

The existing sink integration test was also rerun against the main and fresh quality databases:

```sh
docker compose exec -T processing python3 < tests/verify_postgres_sink.py
```

Replay, empty batch, full transactional rollback and writer SELECT/INSERT/UPDATE with denied DELETE/DDL all passed. These checks do not add permanent probe records. They can update the `updated_at` of an existing aggregate.

## 5. One-million-event benchmark — PASS

```sh
python3 tests/phase2.py prepare --project iot-phase2-benchmark
python3 tests/phase2.py benchmark --project iot-phase2-benchmark
python3 tests/phase2.py snapshot --project iot-phase2-benchmark
```

The independently verified baseline was empty: three zero-offset partitions, zero SQL rows/events and committed Spark batch 0. Only the finite synthetic producer wrote to this benchmark topic. Quality/recovery traffic used other projects. This run generated **1,000,000 additional valid events**, separate from the main project's original 7,005 events.

| Measurement | Actual result |
| --- | --- |
| Requested rate | 1,000 events/s |
| Queued / broker-confirmed | 1,000,000 / 1,000,000 |
| Failed / pending delivery | 0 / 0 |
| Producer measured duration | 1,000.00 seconds |
| Producer measured throughput | 1,000.00 events/s |
| Producer command wall time (including container startup) | 1,002.135 seconds |
| Time through completed reconciliation | 1,008.350 seconds |
| Kafka earliest offsets | 0 / 0 / 0 |
| Kafka latest offsets | 300279 / 339782 / 359939 = 1,000,000 |
| Spark committed offsets | 300279 / 339782 / 359939 |
| Sum of observed Spark input rows | 1,000,000 |
| PostgreSQL SUM(event_count) | 1,000,000 |
| Aggregate rows / distinct sensors | 1,800 / 100 |
| Rows dropped by watermark | 0 |
| Largest observed input-batch duration | 1,275 ms (below the 5,000 ms trigger interval) |
| Peak reported aggregate state-store memory | 85,040 bytes (not total JVM/container memory) |
| Final data batch / subsequent no-data commit | 201 / 202 |
| Final reported Kafka offset backlog | 0 |

SQL checks also confirmed positive event counts, exactly 60-second windows, temperature bounds -40 through 80 and humidity bounds 0 through 100 for all aggregates. No rate reduction or resource adjustment was needed. Other test projects briefly ran on the same Mac, so this is a measured functional load demonstration, not an isolated hardware capacity ceiling or a per-event latency distribution. The reconciliation duration includes polling and evidence collection; it is not a precise last-event database latency measurement.

The finite producer finished during the active work session; the task waited for full reconciliation. Its final data batch started at **2026-12-01T20:19:15.002Z** (21:19:15.002 Europe/Berlin). The later no-data batch 202 retained the same offsets and advanced the watermark. The independent final snapshot sums every observed batch's inputs and checks the same one-million total. [Full benchmark evidence](iot-phase2-benchmark-benchmark.json), [independent final snapshot](iot-phase2-benchmark-snapshot.json).

## 6. Fresh-project reproducibility — PASS

Benchmark, quality-verified and recovery environments each used their own project name, networks, three persistent named volumes and local credential file. Preparation checked that the project's containers/volumes did not already exist. There are no explicit shared volume names, external volumes or fixed `container_name` values.

The final fresh initialization path (`init.sql` including `/opt/iot/reader.sql`) was exercised by quality-verified and recovery. Each began with three zero-offset Kafka partitions, zero aggregates and a successfully committed empty Spark batch. Writer/reader connections and subsequent live processing worked without manual topic creation or schema edits. [Fresh quality baseline](iot-phase2-quality-verified-baseline.json), [fresh recovery baseline](iot-phase2-recovery-baseline.json), [benchmark baseline](iot-phase2-benchmark-baseline.json).

Reproducibility was tested on the same physical Mac with isolated resources. No second-computer or multi-host test is claimed.

## 7. Documentation, security and scope — PASS

The English README covers the project goal, four-component architecture, prerequisites, secret generation, start/stop/test/reader commands, schemas, UTC/units/ranges, Kafka key/retention, watermark behavior, actual tests and limits. The older sink report was condensed into English while preserving measured evidence and removing personal local paths and unnecessary container/anonymous-volume IDs.

All local administrator, writer and reader passwords are distinct. `.env` and all test secret files have mode 0600, are ignored and are not tracked. A private exact-value scan of repository files and container logs found no password values; no secret values were printed. Git whitespace/configuration checks are repeated at completion. Existing staging was respected (the starting index was clean); new work is left unstaged for review.

The tutor's host-level redundancy point is addressed explicitly: all services and volumes share one Mac/VM/disk. RF=1, one database and local Spark provide no independent host redundancy. Persistent volumes and restart policies mitigate container/process failure, not host loss. Off-host backups, retained-log replay and a future multi-host replicated deployment are documented as conceptual mitigations. Backup restoration, physical host failure and a multi-host cluster were not tested.

Other documented limits include 24-hour Kafka retention, `foreachBatch` at-least-once execution with idempotent absolute upserts, no event-ID deduplication, driver `collect()` only for small aggregate batches, trusted producer clocks, no production authentication/TLS/secret manager, and monitoring/progress-file retention needing an operational policy. This is a functional IU Phase 2 backbone, not a production-readiness guarantee. No Phase 3 strategy/reflection or portfolio submission was performed.

## Resource disposition and final review

Quality, quality-verified and recovery resources were stopped using `tests/phase2.py stop`; their volumes and ignored credentials remain for inspection. The benchmark was also stopped after final reconciliation. No main-project volumes, topics or checkpoints were deleted/reset, and no test volumes were deleted.

All reproducible commands are in the README and test tool. A rerun needs new unused `iot-phase2-...` names; the tool deliberately refuses to overwrite an existing environment.

Changed implementation/configuration files: `compose.yaml`, `kafka/init-topic.sh`, `database/init.sql`, `database/reader.sql`, `processing/stream_processor.py`, `.env.example`, `.gitignore`, `scripts/local_env.py`, and `tests/phase2.py`. The producer implementation and Docker base images were retained. Documentation changes include `README.md`, the condensed historical sink report, this report and the JSON measurement/audit artifacts.

Final checks: `git diff --check`, `git diff --cached --check`, both default and `simulation` Compose configuration checks, and Python compilation all passed. `.env` and `.test-state` are not tracked. All new changes remain unstaged; HEAD remains `ac4dfca`. Main PostgreSQL was checked again at 303 rows / 7,005 events after the benchmark. All four test projects (including the aborted first quality attempt) are stopped with three named volumes each retained. [Final audit and captured Git status](phase2-final-audit.json).
