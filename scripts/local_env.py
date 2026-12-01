"""Create local credentials without displaying them; never overwrite existing values."""
import argparse
import os
import secrets
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--file", default=".env")
args = parser.parse_args()
path = Path(args.file)
text = path.read_text() if path.exists() else Path('.env.example').read_text()
lines = text.splitlines()
for key in ('POSTGRES_PASSWORD', 'IOT_WRITER_PASSWORD', 'IOT_READER_PASSWORD'):
    found = False
    for n, line in enumerate(lines):
        if line.startswith(key + '='):
            found = True
            if not line.split('=', 1)[1] or line.split('=', 1)[1].startswith('replace_me'):
                lines[n] = key + '=' + secrets.token_hex(32)
    if not found:
        lines.append(key + '=' + secrets.token_hex(32))
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, 'w') as stream:
    stream.write('\n'.join(lines) + '\n')
path.chmod(0o600)
print('Local credential file ready (mode 0600; values hidden).')
