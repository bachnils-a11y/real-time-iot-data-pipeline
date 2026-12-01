-- Runs once for an empty postgres_data volume. Do not delete volumes to rerun.
\set ON_ERROR_STOP on
\set ECHO none
BEGIN;
SET TIME ZONE 'UTC';

CREATE TABLE public.sensor_aggregates (
    sensor_id VARCHAR(32) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count > 0),
    avg_temperature DOUBLE PRECISION NOT NULL,
    min_temperature DOUBLE PRECISION NOT NULL,
    max_temperature DOUBLE PRECISION NOT NULL,
    avg_humidity DOUBLE PRECISION NOT NULL,
    min_humidity DOUBLE PRECISION NOT NULL,
    max_humidity DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (sensor_id, window_start, window_end),
    CHECK (window_end > window_start)
);

CREATE INDEX idx_sensor_aggregates_window
    ON public.sensor_aggregates (window_start);

-- psql reads the local secret from the container environment; never echo it.
\getenv writer_password IOT_WRITER_PASSWORD
CREATE ROLE iot_writer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD :'writer_password';
\unset writer_password
REVOKE ALL ON DATABASE iot_data FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE iot_data TO iot_writer;
GRANT USAGE ON SCHEMA public TO iot_writer;
GRANT SELECT, INSERT, UPDATE ON public.sensor_aggregates TO iot_writer;
ALTER ROLE iot_writer IN DATABASE iot_data SET timezone TO 'UTC';
COMMIT;

-- Reuse the same idempotent role policy for fresh and existing volumes.
\i /opt/iot/reader.sql
