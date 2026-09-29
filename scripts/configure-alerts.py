#!/usr/bin/env python3
"""Run via sudo on the domestic host. Credentials arrive only over stdin SSH.
Never print secrets; preserve all existing CRM environment settings.
"""
import json
import os
import re
import secrets
import shutil
import sys
import time
from pathlib import Path

if os.geteuid() != 0:
    raise SystemExit('Run with sudo')
incoming = json.load(sys.stdin)
for name in ('FEISHU_APP_ID', 'FEISHU_APP_SECRET'):
    if not re.fullmatch(r'[A-Za-z0-9_-]{6,256}', incoming.get(name, '')):
        raise SystemExit('Invalid Feishu configuration')
crm = Path('/etc/juan-beauty-crm/live.env')
text = crm.read_text()
matches = re.findall(r'^BEAUTY_ALERT_RELAY_SECRET=(.+)$', text, re.M)
shared = matches[-1].strip().strip('"\'') if matches else secrets.token_hex(32)
if not re.fullmatch(r'[A-Za-z0-9_-]{32,256}', shared):
    raise SystemExit('Existing relay secret needs manual review')
env = Path('/etc/feishu-ai-coach/alerts.env')
previous_mentions = re.findall(r'^FEISHU_ALERT_MENTION_IDS=(.*)$', env.read_text(), re.M) if env.exists() else []
mention_ids = incoming.get('FEISHU_ALERT_MENTION_IDS', previous_mentions[-1] if previous_mentions else '')
if mention_ids and any(not re.fullmatch(r'ou_[A-Za-z0-9_-]+', v) for v in mention_ids.split(',')):
    raise SystemExit('Invalid mention open_id')
env.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
os.chmod(env.parent, 0o700)

def atomic_save(path, content):
    if path.exists():
        backup = path.with_name(path.name + '.backup.' + str(time.time_ns()))
        shutil.copyfile(path, backup)
        os.chmod(backup, 0o600)
    temp = path.with_name(path.name + '.next')
    fd = os.open(temp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, 'w') as f:
        f.write(content)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)

if not matches:
    atomic_save(crm, text.rstrip() + '\nBEAUTY_ALERT_RELAY_SECRET=' + shared + '\n')
values = {**{k: incoming[k] for k in ('FEISHU_APP_ID','FEISHU_APP_SECRET')},
          'FEISHU_ALERT_MENTION_IDS': mention_ids,
          'BEAUTY_ALERT_RELAY_SECRET': shared,
          'ALERT_CHAT_ID': 'oc_b5ce2e9ba0a2d20cbdd2b7e4183f74e1',
          'BEAUTY_ALERT_API_BASE': 'http://127.0.0.1:3220/api/beauty/v1', 'ALERT_PORT': '3235'}
atomic_save(env, ''.join(k+'='+v+'\n' for k,v in values.items()))
print('Protected alert configuration installed. CRM restart required on first installation.')
