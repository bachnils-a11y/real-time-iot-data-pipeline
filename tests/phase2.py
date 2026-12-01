"""Real Docker integration checks. Run from repository root; no host Python packages needed."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('action', choices=['prepare', 'snapshot', 'migrate-reader', 'permissions', 'quality', 'recovery', 'benchmark', 'stop'])
parser.add_argument('--project', required=True)
parser.add_argument('--env-file')
args = parser.parse_args()
OWN = args.project.startswith('iot-phase2-')
state = ROOT / '.test-state' / args.project
state.mkdir(parents=True, exist_ok=True)
envfile = Path(args.env_file) if args.env_file else state / 'secrets.env'
base = ['docker', 'compose', '-p', args.project, '--env-file', str(envfile)]


def run(command, data=None, check=True, live=False):
    result = subprocess.run(command, input=data, text=True, stdout=None if live else subprocess.PIPE,
                            stderr=None if live else subprocess.PIPE)
    if check and result.returncode:
        # Never include environment values or arbitrary SQL input in exceptions.
        raise RuntimeError(f"Command failed ({result.returncode}): {' '.join(command[:7])}\n{(result.stderr or '')[-2500:]}")
    return result


def dc(*command, **kwargs):
    return run(base + list(command), **kwargs)


def sql(statement):
    return dc('exec', '-T', 'database', 'psql', '-X', '-U', 'postgres', '-d', 'iot_data', '-At', '-v', 'ON_ERROR_STOP=1', '-c', statement).stdout.strip()


def secrets_map():
    return dict(line.split('=', 1) for line in envfile.read_text().splitlines() if '=' in line and not line.startswith('#'))


def offsets(when='latest'):
    text = dc('exec', '-T', 'kafka', '/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', 'kafka:9092', '--topic', 'sensor-events', '--time', when).stdout
    return {line.split(':')[1]: int(line.split(':')[2]) for line in text.splitlines() if line.startswith('sensor-events:')}


CHECKPOINT_SCRIPT = '''import json
from pathlib import Path
p=Path('/checkpoints/postgres')
commits=sorted(int(f.name) for f in (p/'commits').glob('*') if f.name.isdigit())
observations=sorted((p/'observations').glob('*.json'))
progress=[json.loads(f.read_text()) for f in observations]
latest=progress[-1] if progress else {}
result={'commit_batch':commits[-1] if commits else None,'progress':latest,'observed_batches':len(progress),
'watermark_dropped':sum(s.get('numRowsDroppedByWatermark',0) for x in progress for s in x.get('stateOperators',[])),
'input_rows_observed':sum(x.get('numInputRows',0) for x in progress),
'max_input_batch_duration_ms':max((x.get('batchDuration',0) for x in progress if x.get('numInputRows',0)),default=0),
'peak_state_memory_bytes':max((s.get('memoryUsedBytes',0) for x in progress for s in x.get('stateOperators',[])),default=0)}
if commits:
    lines=(p/'offsets'/str(commits[-1])).read_text().splitlines()
    result['committed_offsets']=json.loads(lines[-1]).get('sensor-events',{})
print(json.dumps(result))
'''


def checkpoint():
    return json.loads(dc('exec', '-T', 'processing', 'python3', '-c', CHECKPOINT_SCRIPT).stdout)


def total():
    rows, events = sql('SELECT count(*),coalesce(sum(event_count),0) FROM public.sensor_aggregates').split('|')
    return {'aggregate_rows': int(rows), 'events': int(events)}


def snapshot():
    return {'sql': total(), 'earliest': offsets('earliest'), 'latest': offsets(), 'checkpoint': checkpoint()}


def save(name, value):
    target = ROOT / 'docs' / f'{args.project}-{name}.json'
    target.write_text(json.dumps(value, indent=2) + '\n')
    print(json.dumps(value, indent=2), flush=True)


def wait_for(expected, target=None, watermark=None, timeout=300):
    deadline = time.monotonic() + timeout
    target = target if target is not None else offsets()
    last = None
    while time.monotonic() < deadline:
        stats, cp = total(), checkpoint()
        wm = cp.get('progress', {}).get('eventTime', {}).get('watermark', '')
        last = {'sql': stats, 'checkpoint': cp}
        caught_up = cp.get('committed_offsets') == target
        wm_ok = watermark is None or (wm and datetime.fromisoformat(wm.replace('Z', '+00:00')) >= watermark)
        if stats['events'] == expected and caught_up and wm_ok:
            return last
        if stats['events'] > expected:
            raise AssertionError(f'Unexpected SQL total: {stats}, expected {expected}')
        time.sleep(2)
    raise TimeoutError(json.dumps({'expected': expected, 'target': target, 'last': last}))


INJECT_SCRIPT = '''import json,sys
from confluent_kafka import Producer
p=Producer({'bootstrap.servers':'kafka:9092','acks':'all','enable.idempotence':True,'partitioner':'murmur2_random'})
delivered=0
failed=0
def callback(err,msg):
 global delivered,failed
 if err: failed+=1
 else: delivered+=1
for event in json.load(sys.stdin):
 value=event if isinstance(event,str) else json.dumps(event)
 key='sensor-001' if isinstance(event,str) else event.get('sensor_id','sensor-001')
 p.produce('sensor-events',key=str(key),value=value,callback=callback)
 p.poll(0)
remaining=p.flush(30)
assert not failed and not remaining
print(json.dumps({'delivered':delivered,'failed':failed,'pending':remaining}))
'''


def inject(events):
    output = dc('run', '--rm', '--no-deps', '-T', 'producer', 'python', '-c', INJECT_SCRIPT, data=json.dumps(events)).stdout
    # First-run image build messages may precede the producer's JSON result.
    result = json.loads(output.strip().splitlines()[-1])
    assert result['delivered'] == len(events), result
    return result


def event(label, timestamp, sensor='sensor-001', temperature=20.0, humidity=50.0):
    return {'event_id': f'{args.project}-{label}-{secrets.token_hex(4)}', 'sensor_id': sensor,
            'event_time': timestamp.isoformat(), 'temperature': temperature, 'humidity': humidity}


def require_owned():
    if not OWN:
        raise SystemExit('Artificial events and lifecycle tests require an iot-phase2- project.')


def prepare():
    require_owned()
    if envfile.exists():
        raise SystemExit('Refusing to overwrite an existing test environment. Choose a new project name.')
    # Fail before startup if this project already owns any persistent resources.
    existing = run(['docker', 'volume', 'ls', '-q', '--filter', f'label=com.docker.compose.project={args.project}']).stdout
    containers = run(['docker', 'ps', '-aq', '--filter', f'label=com.docker.compose.project={args.project}']).stdout
    assert not existing.strip() and not containers.strip(), 'Project is not fresh'
    fd = os.open(envfile, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as stream:
        for key in ('POSTGRES_PASSWORD', 'IOT_WRITER_PASSWORD', 'IOT_READER_PASSWORD'):
            stream.write(key + '=' + secrets.token_hex(32) + '\n')
        stream.write('NUM_SENSORS=100\nEVENTS_PER_SECOND=1000\nMAX_EVENTS=1000000\nRANDOM_SEED=42\n')
    dc('config', '--quiet')
    dc('up', '-d', '--build', 'processing', live=True)
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        result = dc('exec', '-T', 'processing', 'python3', '-c', CHECKPOINT_SCRIPT, check=False)
        if result.returncode == 0:
            cp = json.loads(result.stdout)
            if cp['commit_batch'] is not None:
                break
        time.sleep(2)
    else:
        raise TimeoutError('Spark did not complete its initial batch')
    baseline = snapshot()
    assert baseline['sql']['events'] == 0 and sum(baseline['latest'].values()) == 0, baseline
    assert len(baseline['latest']) == 3
    save('baseline', baseline)


def migrate_reader():
    password = secrets_map()['IOT_READER_PASSWORD']
    assert password and not password.startswith('replace_me')
    script = (ROOT / 'database/reader.sql').read_text()
    dc('exec', '-T', 'database', 'sh', '-c',
       'IFS= read -r IOT_READER_PASSWORD; export IOT_READER_PASSWORD; exec psql -X -U postgres -d iot_data -v ON_ERROR_STOP=1',
       data=password + '\n' + script)
    print('Reader migration committed; no aggregate data changed.')


PERMISSIONS_SCRIPT = '''import json,sys,psycopg
password=sys.stdin.read().strip()
results={}
with psycopg.connect(host='database',dbname='iot_data',user='iot_reader',password=password,autocommit=True) as c:
 with c.cursor() as cur:
  cur.execute('SELECT current_user,coalesce(sum(event_count),0) FROM sensor_aggregates')
  user,count=cur.fetchone()
  assert user=='iot_reader'
  results['read_events']=int(count)
  cur.execute("SELECT rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls FROM pg_roles WHERE rolname=current_user")
  assert not any(cur.fetchone())
  commands={
   'insert':"INSERT INTO sensor_aggregates SELECT * FROM sensor_aggregates WHERE false",
   'update':"UPDATE sensor_aggregates SET event_count=event_count WHERE false",
   'delete':"DELETE FROM sensor_aggregates WHERE false",
   'truncate':"TRUNCATE sensor_aggregates",
   'create_table':"CREATE TABLE public.reader_forbidden(id int)",
   'create_temp':"CREATE TEMP TABLE reader_forbidden(id int)",
   'create_schema':"CREATE SCHEMA reader_forbidden",
   'create_role':"CREATE ROLE reader_forbidden",
   'drop_table':"DROP TABLE sensor_aggregates"}
  for name,query in commands.items():
   # Roll back even if a forbidden statement unexpectedly succeeds.
   cur.execute('BEGIN')
   try:
    cur.execute(query)
   except psycopg.errors.InsufficientPrivilege:
    results[name]='denied'
   else:
    raise AssertionError('Unexpected permission: '+name)
   finally:
    cur.execute('ROLLBACK')
print(json.dumps(results))
'''


def permissions():
    result = dc('exec', '-T', 'processing', 'python3', '-c', PERMISSIONS_SCRIPT,
                data=secrets_map()['IOT_READER_PASSWORD'])
    save('permissions', json.loads(result.stdout))


def quality():
    require_owned()
    before = snapshot()
    assert before['sql']['events'] == 0 and sum(before['latest'].values()) == 0
    t = datetime(2026, 1, 1, tzinfo=timezone.utc)
    good = event('template', t + timedelta(seconds=10))
    invalid = {'malformed_json': '{invalid-json', 'missing_event_id': {k:v for k,v in good.items() if k != 'event_id'},
               'missing_sensor': {k:v for k,v in good.items() if k != 'sensor_id'},
               'missing_temperature': {k:v for k,v in good.items() if k != 'temperature'},
               'missing_humidity': {k:v for k,v in good.items() if k != 'humidity'},
               'missing_time': {k:v for k,v in good.items() if k != 'event_time'}}
    for label, field, value in [
        ('unknown_sensor','sensor_id','sensor-101'), ('numeric_event_id','event_id',123),
        ('empty_id','event_id','  '), ('string_temperature','temperature','20.0'),
        ('string_humidity','humidity','50.0'), ('bad_timestamp','event_time','not-a-time'),
        ('non_utc','event_time','2026-01-01T00:00:10+02:00'), ('naive_time','event_time','2026-01-01T00:00:10'),
        ('low_temperature','temperature',-40.01), ('high_temperature','temperature',80.01),
        ('low_humidity','humidity',-0.01), ('high_humidity','humidity',100.01),
        ('null_temperature','temperature',None), ('array_humidity','humidity',[50])]:
        invalid[label] = dict(good, **{field:value})
    controls = [event('initial', t+timedelta(seconds=10)),
                event('lower_boundary',t+timedelta(seconds=40),'sensor-002',-40.0,0.0),
                event('upper_boundary',t+timedelta(seconds=40),'sensor-003',80.0,100.0)]
    delivery = inject(list(invalid.values()) + controls)
    initial = wait_for(3, watermark=t+timedelta(seconds=10))
    inject([event('within_watermark',t+timedelta(seconds=25)),
            event('older_but_window_open',t+timedelta(seconds=5))])
    inside = wait_for(5)
    inject([event('advance',t+timedelta(seconds=100),'sensor-003')])
    advanced = wait_for(6, watermark=t+timedelta(seconds=70))
    inject([event('outside_closed_window',t+timedelta(seconds=20)),
            event('within_new_window',t+timedelta(seconds=85))])
    final = wait_for(7)
    assert final['checkpoint']['watermark_dropped'] == 1, final
    actual = sql("SELECT sensor_id,to_char(window_start AT TIME ZONE 'UTC','HH24:MI:SS'),event_count FROM sensor_aggregates ORDER BY sensor_id,window_start")
    expected = 'sensor-001|00:00:00|3\nsensor-001|00:01:00|1\nsensor-002|00:00:00|1\nsensor-003|00:00:00|1\nsensor-003|00:01:00|1'
    assert actual == expected, actual
    assert sql("SELECT min_temperature||'|'||max_temperature||'|'||avg_temperature||'|'||min_humidity||'|'||max_humidity||'|'||avg_humidity FROM sensor_aggregates WHERE sensor_id='sensor-001' AND window_start='2026-01-01T00:00:00Z'") == '20|20|20|50|50|50'
    save('quality', {'invalid_cases':list(invalid), 'initial_delivery':delivery,
                     'expected_accepted':7,'actual_rows':actual.splitlines(),
                     'initial':initial,'within':inside,'advanced':advanced,'final':snapshot()})


def recovery():
    require_owned()
    # Use a separate real-time project, never the artificial quality timeline or benchmark.
    before = snapshot()
    assert before['sql']['events'] == 0 and sum(before['latest'].values()) == 0
    now = datetime.now(timezone.utc)
    inject([event(f'recovery-baseline-{i}', now) for i in range(10)])
    wait_for(10)
    baseline = snapshot()
    dc('stop', '-t', '60', 'processing')
    queued_at = datetime.now(timezone.utc)
    delivery = inject([event(f'recovery-outage-{i}', queued_at) for i in range(250)])
    during = {'sql':total(), 'latest':offsets()}
    assert during['sql']['events'] == 10
    assert sum(during['latest'].values()) == 260
    dc('start', 'processing')
    recovered = wait_for(260, timeout=300)
    assert recovered['checkpoint']['commit_batch'] > baseline['checkpoint']['commit_batch']
    dc('restart', '-t', '60', 'processing')
    wait_for(260, timeout=300)
    # Confirm a new committed batch after restart by sending one additional marked event.
    inject([event('recovery-after-second-restart',datetime.now(timezone.utc))])
    wait_for(261)
    save('recovery', {'baseline':baseline,'outage_delivery':delivery,'during_outage':during,
                      'recovered':recovered,'expected_final':261,'final':snapshot()})


def benchmark():
    require_owned()
    before = snapshot()
    assert before['sql']['events'] == 0 and sum(before['latest'].values()) == 0
    started = time.monotonic()
    result = dc('run', '--rm', '--no-deps', '-T', '-e', 'MAX_EVENTS=1000000', '-e', 'EVENTS_PER_SECOND=1000', 'producer')
    producer_seconds = time.monotonic() - started
    (state/'producer-output.txt').write_text(result.stdout)
    summary = result.stdout.split('--- Producer Summary ---')[-1].strip()
    assert 'Delivered events: 1000000' in summary and 'Failed events: 0' in summary and 'Pending events: 0' in summary, summary
    latest = offsets()
    assert sum(latest.values()) == 1000000
    completed = wait_for(1000000, latest, timeout=900)
    final = snapshot()
    aggregate_quality = json.loads(sql("SELECT json_build_object('sensors',count(DISTINCT sensor_id),'positive_counts',bool_and(event_count>0),'sixty_second_windows',bool_and(window_end-window_start=interval '60 seconds'),'temperature_range_ok',bool_and(min_temperature>=-40 AND max_temperature<=80),'humidity_range_ok',bool_and(min_humidity>=0 AND max_humidity<=100)) FROM sensor_aggregates"))
    assert aggregate_quality == dict(sensors=100, positive_counts=True, sixty_second_windows=True, temperature_range_ok=True, humidity_range_ok=True)
    assert all(v == 0 for v in final['earliest'].values()), final
    assert final['checkpoint']['watermark_dropped'] == 0
    assert final['checkpoint']['input_rows_observed'] == 1000000
    save('benchmark', {'baseline':before,'target_events_per_second':1000,'additional_events':1000000,
                       'producer_summary':summary,'producer_command_wall_seconds':round(producer_seconds,3),
                       'end_to_end_seconds':round(time.monotonic()-started,3),
                       'aggregate_quality':aggregate_quality,'completed':completed,'final':final})


if args.action == 'prepare':
    prepare()
elif args.action == 'snapshot':
    save('snapshot', snapshot())
elif args.action == 'migrate-reader':
    migrate_reader()
elif args.action == 'permissions':
    permissions()
elif args.action == 'quality':
    quality()
elif args.action == 'recovery':
    recovery()
elif args.action == 'benchmark':
    benchmark()
elif args.action == 'stop':
    require_owned()
    dc('stop', '-t', '60', live=True)
    print('Stopped this test project; all volumes retained.')
