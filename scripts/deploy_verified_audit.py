"""Deploy the operator-approved, verified local frontend; preserve financial journals."""
from pathlib import Path
import datetime
import hashlib
import json
import shutil
import sqlite3
import zipfile

root = Path(__file__).resolve().parents[1]
proof = json.loads((root/'data/test-reports/20261208T210720Z.json').read_text())
assert not proof['source_changed_during_run'] and not proof['failures'] and not proof['errors']
for name, digest in proof['source_hashes'].items():
    assert hashlib.sha256((root/name).read_bytes()).hexdigest() == digest, name
backup = root/'data/deploy-backups'/datetime.datetime.now().strftime('%Y%m%d-%H%M%S')
backup.mkdir(parents=True)
shutil.copytree(root/'router/web/dist', backup/'served-dist')
shutil.copytree(root/'data/audit-20261209-baseline', backup/'audit-baseline')
with zipfile.ZipFile(backup/'source-candidate.zip','w',zipfile.ZIP_DEFLATED) as archive:
    for base in ('router','bridge','scripts','docs'):
        for path in (root/base).rglob('*'):
            if path.is_file() and not any(part in path.parts for part in ('node_modules','bin','obj','__pycache__','dist')) and path.suffix in ('.py','.cs','.csproj','.sln','.ts','.tsx','.css','.md','.mjs'):
                archive.write(path,str(path.relative_to(root)))
for name in ('router-live.db','manual-pairs-live.db','arbitrage-live.db'):
    source=sqlite3.connect(str(root/'data'/name))
    target=sqlite3.connect(str(backup/name))
    try:
        source.backup(target)
        assert target.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
    finally:
        target.close();source.close()
stage=root/'data/audit-web-20261209'
shutil.copytree(stage/'assets',root/'router/web/dist/assets',dirs_exist_ok=True)
shutil.copy2(stage/'index.html',root/'router/web/dist/index.html')
record=dict(backup=str(backup),status='assets deployed; restart pending',source_suite='20261208T210720Z',tests=proof['tests'],credentials_changed=False)
(root/'data/deployment-audit-20261209.json').write_text(json.dumps(record,indent=2))
print(json.dumps(record))
