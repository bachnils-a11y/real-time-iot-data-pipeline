-- Safe for both fresh initialization and explicit migration of an existing volume.
\set ON_ERROR_STOP on
\set ECHO none
\getenv reader_password IOT_READER_PASSWORD
BEGIN;
SET LOCAL log_statement = 'none';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'iot_reader') THEN
        CREATE ROLE iot_reader;
    END IF;
    IF EXISTS (SELECT FROM pg_auth_members
               WHERE member = (SELECT oid FROM pg_roles WHERE rolname = 'iot_reader')) THEN
        RAISE EXCEPTION 'iot_reader has unexpected memberships; review before migration';
    END IF;
    IF EXISTS (SELECT FROM pg_shdepend
               WHERE refclassid = 'pg_authid'::regclass
                 AND refobjid = (SELECT oid FROM pg_roles WHERE rolname = 'iot_reader')
                 AND deptype = 'o') THEN
        RAISE EXCEPTION 'iot_reader owns objects; review ownership before migration';
    END IF;
END $$;
ALTER ROLE iot_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD :'reader_password';
\unset reader_password
REVOKE ALL ON DATABASE iot_data FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON DATABASE iot_data FROM iot_reader;
REVOKE ALL ON SCHEMA public FROM iot_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM iot_reader;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM iot_reader;
GRANT CONNECT ON DATABASE iot_data TO iot_reader;
GRANT USAGE ON SCHEMA public TO iot_reader;
GRANT SELECT ON public.sensor_aggregates TO iot_reader;
ALTER ROLE iot_reader IN DATABASE iot_data SET timezone TO 'UTC';
COMMIT;
