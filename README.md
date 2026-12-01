# Real-time IoT data pipeline

An IU Data Engineering (DLMDSEDE02), Task 2, Phase 2 prototype: a reproducible local backbone for monitoring temperature and humidity in industrial buildings. It generates sensor measurements, buffers them durably, validates and aggregates them, and serves the results through read-only SQL. A reporting frontend, cloud deployment, Kubernetes, and Phase 3 work are outside scope.

## Architecture

```mermaid
flowchart LR
    P[Python 3.12 Producer\n100 simulated sensors] -->|JSON, sensor_id key| K[Kafka 4.3.2\nsensor-events, 3 partitions, RF 1]
    K --> S[Spark 4.0.1\nlocal 2 cores, 2 GiB driver\nvalidation and event-time windows]
    S -->|transactional absolute upserts| D[PostgreSQL 17\nsensor_aggregates]
    R[Read-only SQL client\niot_reader] --> D
    K --- V1[(Kafka volume)]
    S --- V2[(Checkpoint volume)]
    D --- V3[(PostgreSQL volume)]
```

There are four business components. `kafka-init` is a short-lived infrastructure helper using the same Kafka image. It creates the topic idempotently, checks three partitions and RF=1, and sets 24-hour retention. Producer and processing wait for its successful exit. The producer uses the optional `simulation` profile; the initializer has no profile. Processing joins the Kafka network and the internal database network. The database has no published host port.

## Requirements and first start

Use Docker Desktop with Compose v2 and host Python 3 (standard library only). The measured Mac environment provided Docker with 8 CPUs and about 7.75 GiB RAM. Allow several GiB of disk space. First builds and each new processing container need internet access for images, Python dependencies and Spark's Maven Kafka connector. Image tags are versioned but not digest-pinned; PostgreSQL patch versions can change.

From the cloned repository:

```sh
python3 scripts/local_env.py
docker compose config --quiet
docker compose up -d --build processing
docker compose ps -a
docker compose logs kafka-init
docker compose logs --tail=20 processing
```

The credential helper creates three different random passwords in ignored `.env`, sets mode `0600`, and preserves existing non-placeholder values. Do not print `.env` or expanded `docker compose config`, commit secrets, or put passwords on command lines. Docker administrators can inspect container environments; this is local secret hygiene, not a production secret manager.

Generate a finite sample with the optional producer:

```sh
docker compose --profile simulation run --rm -e MAX_EVENTS=1000 -e EVENTS_PER_SECOND=100 producer
```

`NUM_SENSORS=100`, `RANDOM_SEED=42`, `EVENTS_PER_SECOND=100` and `MAX_EVENTS=1000` are defaults. `MAX_EVENTS=0` runs indefinitely. The seeded sensor/value sequence repeats; UUID run IDs and UTC wall-clock timestamps intentionally change. Producer delivery callbacks distinguish queued, broker-confirmed, failed and pending messages; failed/incomplete delivery exits nonzero. Kafka producer idempotence handles transport retries.

Stop and resume while retaining data:

```sh
docker compose stop
docker compose up -d processing
```

Never use `down -v`, delete checkpoint files, or reset the topic to restart. Do not run two Spark queries against the same checkpoint. Changing stateful grouping/window settings can require a planned migration to a separate checkpoint and result store.

## Existing installations: reader migration

PostgreSQL initialization scripts run only for an empty database volume. For an existing installation, generate the missing reader secret and explicitly apply the idempotent migration:

```sh
python3 scripts/local_env.py
python3 tests/phase2.py migrate-reader --project real-time-iot-data-pipeline --env-file .env
python3 tests/phase2.py permissions --project real-time-iot-data-pipeline --env-file .env
```

Use the actual original Compose project name if different. The migration receives the reader password through standard input, makes no data changes, and refuses unexpected role memberships or object ownership. It grants only database `CONNECT`, schema `USAGE`, and `SELECT` on `sensor_aggregates`, revoking public database privileges (including temporary-table creation). The writer retains only `SELECT`, `INSERT`, `UPDATE` plus connection/schema usage. Neither application role owns the schema or table or has administrative flags. Future tables require explicit grants. If passwords for existing administrator/writer roles are lost, generating a new `.env` alone does not change those database roles.

## Read-only SQL

This command opens a real TCP connection as `iot_reader` inside the database container, without publishing PostgreSQL. Enter the reader password at the hidden prompt (for an existing container migrated without recreation, use the test below to read without needing its environment updated):

```sh
docker compose exec database psql -h 127.0.0.1 -U iot_reader -d iot_data -W
```

Then run:

```sql
SELECT current_user;
SELECT count(*) AS aggregate_rows, sum(event_count) AS total_events
FROM public.sensor_aggregates;
SELECT sensor_id, window_start, event_count, avg_temperature, avg_humidity
FROM public.sensor_aggregates
ORDER BY window_start DESC, sensor_id LIMIT 20;
```

For an automated reader connection with the password supplied privately by the local test tool:

```sh
python3 tests/phase2.py permissions --project real-time-iot-data-pipeline --env-file .env
```

It checks successful SELECT and actual rejected INSERT, UPDATE, DELETE, TRUNCATE, CREATE TABLE, temporary table, schema, role, and DROP TABLE operations. Each negative probe runs in a rolled-back transaction.

## Event and result schemas

Kafka topic: `sensor-events`; exactly three partitions, one replica, 24-hour time retention. This is a retention policy, not a guarantee of deletion at precisely 24 hours (segment rolling and cleanup scheduling apply). UTF-8 JSON messages use `sensor_id` as the Kafka key. Ordering is per partition, not global. There is no Kafka authentication or TLS in this local prototype.

```json
{"event_id":"unique-run-id-00000001","sensor_id":"sensor-001","event_time":"2026-12-01T12:00:00.123456+00:00","temperature":22.5,"humidity":45.2}
```

| Field | Accepted value |
| --- | --- |
| `event_id` | Nonblank JSON string; unique per generated event |
| `sensor_id` | JSON string `sensor-001` through `sensor-100` by default |
| `event_time` | Valid ISO timestamp with `T`, seconds, optional fractional seconds, and explicit UTC `Z` or `+00:00` |
| `temperature` | JSON number, inclusive -40 to 80 degrees Celsius |
| `humidity` | JSON number, inclusive 0 to 100 percent relative humidity |

Required fields must be present and non-null. Numeric strings, arrays, malformed JSON, unknown sensors and invalid dates are filtered out before aggregation. Extra fields are ignored. Invalid events remain in Kafka until retention removes them; there is no quarantine service. Explicit variant type checks prevent Spark's normal string coercion from accepting wrong JSON types. Timestamps are interpreted and stored in UTC. Trusted producer clocks are assumed; a faulty future event time can advance the watermark.

Spark uses 60-second event-time tumbling windows `[start, end)`, a 30-second watermark delay, a five-second processing trigger and Update output mode. The watermark follows observed event time across completed batches, not wall-clock elapsed time. For this window aggregation, state is removed when a window ends at/before the applied watermark. An event older than the watermark can still update a window whose end is later than the watermark; the quality test proves both cases. Without new event time, waiting alone does not advance it. See [Spark 4.0.1's streaming guide](https://spark.apache.org/docs/4.0.1/streaming/apis-on-dataframes-and-datasets.html) for the guarantees and Update-mode semantics.

`public.sensor_aggregates` contains:

| Column | Type / meaning |
| --- | --- |
| `sensor_id` | `VARCHAR(32)` |
| `window_start`, `window_end` | `TIMESTAMPTZ`, UTC window bounds |
| `event_count` | Positive `BIGINT` |
| `avg_temperature`, `min_temperature`, `max_temperature` | `DOUBLE PRECISION`, degrees Celsius |
| `avg_humidity`, `min_humidity`, `max_humidity` | `DOUBLE PRECISION`, percent |
| `updated_at` | `TIMESTAMPTZ`, last database write |

Primary key: `(sensor_id, window_start, window_end)`; index on `window_start`; averages rounded to two decimal places. Each nonempty batch is one database transaction. Upserts **replace** absolute cumulative aggregates, so retrying the same batch does not add its count again. `foreachBatch` itself provides at-least-once execution. There is no application-level `event_id` deduplication: separately submitted duplicate events count again. End-to-end exactly-once for arbitrary external writers/replays is not claimed. Replay into a new result database/checkpoint must be planned together; replaying partial history into old aggregates can overwrite totals.

## Reproducible integration tests

`tests/phase2.py` runs actual Docker, Kafka, Spark and PostgreSQL operations. Only the standard Python library is needed on the host. Run one action at a time for each project. Fresh project names must start with `iot-phase2-`; choose unused names for another run. Preparation refuses existing project containers/volumes and never overwrites test credentials. Compose has no `container_name`, external volumes or explicit shared volume names; all persistent resources are project-scoped.

Run quality and recovery separately so their records never enter the benchmark:

```sh
python3 tests/phase2.py prepare --project iot-phase2-quality
python3 tests/phase2.py permissions --project iot-phase2-quality
python3 tests/phase2.py quality --project iot-phase2-quality
python3 tests/phase2.py stop --project iot-phase2-quality

python3 tests/phase2.py prepare --project iot-phase2-recovery
python3 tests/phase2.py recovery --project iot-phase2-recovery
python3 tests/phase2.py stop --project iot-phase2-recovery

python3 tests/phase2.py prepare --project iot-phase2-benchmark
python3 tests/phase2.py permissions --project iot-phase2-benchmark
python3 tests/phase2.py benchmark --project iot-phase2-benchmark
python3 tests/phase2.py stop --project iot-phase2-benchmark
```

The benchmark sends **1,000,000 new events**, at a requested 1,000/s (about 16 minutes 40 seconds plus startup/draining). It requires a zero-offset/zero-SQL baseline, no other test traffic, broker acknowledgments, earliest/latest offsets, committed Spark offsets, and SQL total exactly 1,000,000. It waits for completion and fails on timeout or disagreement. It is not a capacity-ceiling test. Background work on the same Mac can affect measurements.

Quality tests use a historical artificial timeline only in their own project. Recovery stops Spark, sends 250 marked records while stopped, resumes the same checkpoint, checks offsets/SQL, restarts again and confirms another live event. Reports in `docs/iot-phase2-*.json` contain measured counters and completed-batch progress. Local passwords and raw producer output stay under ignored `.test-state/`. Spark progress observations are persisted under its checkpoint and contain metadata, not payloads. These evidence files grow with run length; a long-running deployment needs a monitoring/retention policy.

Inspect an active test without injecting messages:

```sh
python3 tests/phase2.py snapshot --project iot-phase2-benchmark
docker compose -p iot-phase2-benchmark --env-file .test-state/iot-phase2-benchmark/secrets.env logs --tail=10 processing
```

For the previously implemented sink replay, rollback, and writer-permission test (requires an existing aggregate):

```sh
docker compose exec -T processing python3 < tests/verify_postgres_sink.py
```

All test stop commands retain volumes and credentials for review. They do not remove main-project resources. No automated cleanup deletes volumes. See [the Phase 2 verification report](docs/phase2-verification.md) for actual results and resource disposition, and [the earlier sink report](docs/postgresql-integration-verification.txt) for the original 7,005-event baseline.

## Measured result on 1 December 2026

All seven work packages passed on the local Mac. The isolated benchmark broker-confirmed and processed **1,000,000 new events in 1,000.00 producer seconds (1,000.00 events/s)**, with zero failed/pending deliveries. Kafka end offsets and Spark commits were **300279 / 339782 / 359939**; PostgreSQL stored **1,000,000 events in 1,800 aggregate rows**. Complete reconciliation took 1,008.350 seconds including startup/polling/evidence collection. No benchmark watermark drops occurred.

The quality run reconciled **28 inputs = 20 invalid + 1 watermark rejection + 7 accepted**. Recovery reconciled **10 baseline + 250 outage + 1 post-restart = 261**, with no duplicate counting. The main project remained at **7,005 events / 303 rows**. Test containers were stopped and volumes retained. See [the verification report](docs/phase2-verification.md) for commands, evidence, the initial test-harness correction, and precise limits.

## Fault tolerance and host-level redundancy

Kafka, PostgreSQL and Spark checkpoints survive container restarts through named volumes. Kafka and PostgreSQL use `unless-stopped`; Spark also restarts on process failure and reuses its checkpoint. Healthchecks gate initial startup; Compose dependencies do not continuously repair downstream applications after every later dependency failure ([Compose startup order](https://docs.docker.com/compose/how-tos/startup-order/)). SQL failures roll back the batch and fail the query, so restart can replay rather than silently acknowledge a failed batch. `failOnDataLoss=true` makes missing Kafka history explicit.

**Tutor feedback: all four components and all volumes share one physical host.** Container separation does not provide host-level redundancy. A Mac/VM/disk failure can stop the entire pipeline or lose data; RF=1 has no second Kafka replica. Restart policies mitigate process failures only. Persistent volumes are not backups.

Conceptual mitigations are tested backups of PostgreSQL and checkpoint/configuration state, replay from retained Kafka history, and an off-host raw archive when the recovery horizon must exceed 24 hours. Actual high availability would require independent hosts/failure domains, multiple Kafka brokers with appropriate replication and minimum ISR, a replicated PostgreSQL service, and fault-tolerant Spark compute/checkpoint storage. Consistent recovery must coordinate database results, offsets and state. These are design extensions, not implemented or tested here; no second physical computer was tested.

Other limits: local Spark execution, one broker, one database, bounded Kafka replay history, no durable raw archive, no event-ID deduplication, and driver-side `collect()` suitable only for these small aggregated batches (not raw event collection). The internal DB network and limited roles reduce exposure but do not protect against a Docker/host administrator. This fulfills a functional academic backbone demonstration, not a production-readiness guarantee.
