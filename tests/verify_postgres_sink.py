"""Run inside the processing container; credentials stay in its environment."""
import glob
import os
import platform
import sys
from datetime import datetime, timezone
from types import SimpleNamespace

sys.path[:0] = ['/app'] + glob.glob('/opt/spark/python/lib/*.zip')
import psycopg
from psycopg.rows import dict_row
import pyspark
from stream_processor import write_to_postgres

print(f'Runtime: Python {platform.python_version()}, {platform.machine()}, Spark {pyspark.__version__}, psycopg {psycopg.__version__}, implementation={psycopg.pq.__impl__}')

def connect():
    return psycopg.connect(
        host=os.environ['DB_HOST'], dbname=os.environ['DB_NAME'],
        user=os.environ['DB_USER'], password=os.environ['DB_PASSWORD'],
        options='-c timezone=UTC', row_factory=dict_row,
    )

class Batch:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows

with connect() as connection:
    with connection.cursor() as cursor:
        cursor.execute('SELECT current_user, current_setting(\'TimeZone\') AS timezone')
        print('Connection:', cursor.fetchone())
        cursor.execute('SELECT count(*) AS rows, sum(event_count) AS events FROM sensor_aggregates')
        before = cursor.fetchone()
        cursor.execute('SELECT * FROM sensor_aggregates ORDER BY window_start DESC, sensor_id DESC LIMIT 1')
        existing = cursor.fetchone()
assert existing, 'Run only after the baseline data has been written'

# Reapply the same cumulative aggregate twice; neither rows nor counts may grow.
row = SimpleNamespace(**existing)
write_to_postgres(Batch([row]), 'verification-replay-1')
write_to_postgres(Batch([row]), 'verification-replay-2')
write_to_postgres(Batch([]), 'verification-empty')
with connect() as connection:
    with connection.cursor() as cursor:
        cursor.execute('SELECT count(*) AS rows, sum(event_count) AS events FROM sensor_aggregates')
        assert cursor.fetchone() == before
print('Replay and empty batch: PASS (row count and event sum unchanged)')

# First row is valid, second violates the count CHECK. The complete batch must roll back.
probe = dict(existing, sensor_id='rollback-probe', window_start=datetime(2026, 12, 1, tzinfo=timezone.utc), window_end=datetime(2026, 12, 1, 0, 1, tzinfo=timezone.utc), event_count=1)
try:
    write_to_postgres(Batch([SimpleNamespace(**probe), SimpleNamespace(**dict(probe, event_count=0))]), 'verification-rollback')
except psycopg.errors.CheckViolation:
    pass
else:
    raise AssertionError('Expected a database check violation')
with connect() as connection:
    with connection.cursor() as cursor:
        cursor.execute("SELECT count(*) AS count FROM sensor_aggregates WHERE sensor_id = 'rollback-probe'")
        assert cursor.fetchone()['count'] == 0
        cursor.execute('SELECT count(*) AS rows, sum(event_count) AS events FROM sensor_aggregates')
        assert cursor.fetchone() == before
        cursor.execute("SELECT has_table_privilege(current_user, 'sensor_aggregates', 'SELECT') AS read, has_table_privilege(current_user, 'sensor_aggregates', 'INSERT') AS insert, has_table_privilege(current_user, 'sensor_aggregates', 'UPDATE') AS update, has_table_privilege(current_user, 'sensor_aggregates', 'DELETE') AS delete, has_schema_privilege(current_user, 'public', 'CREATE') AS create, has_database_privilege(current_user, current_database(), 'CREATE') AS create_db")
        rights = cursor.fetchone()
        assert rights == dict(read=True, insert=True, update=True, delete=False, create=False, create_db=False), rights
        print('Writer privileges:', rights)
print('Atomic rollback: PASS (no probe row persisted; original totals unchanged)')
