"""Windows server lifecycle and native feeder installation. Never prints secrets."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import time
from urllib.request import urlopen

ROOT=Path(__file__).resolve().parents[1]


def port_busy():
    with socket.socket() as client:
        client.settimeout(1)
        return client.connect_ex(('127.0.0.1',8091))==0


def configure():
    for name in ('config','data','logs'):(ROOT/name).mkdir(exist_ok=True)
    path=ROOT/'config'/'router-runtime.json'
    settings=json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}
    settings['tick_transport']='native'
    path.write_text(json.dumps(settings,indent=2)+'\n',encoding='utf-8')
    token=ROOT/'data'/'native-feeder.token'
    if not token.exists():
        with token.open('x',encoding='utf-8') as handle:handle.write(secrets.token_urlsafe(32))
    if len(token.read_text(encoding='utf-8').strip())<32:
        raise ValueError('Invalid native token; restore a valid token before continuing')


def install_feeder(directory):
    target=Path(directory).resolve(strict=True)
    source=ROOT/'native'/'bin'
    files=['FxCubicTOBFeeder.exe','MetaQuotes.MT5CommonAPI64.dll',
           'MetaQuotes.MT5GatewayAPI64.dll','MT5APIGateway64.dll']
    # Preflight every file before modifying a potentially shared SDK installation.
    for name in files:
        if not (source/name).is_file():raise FileNotFoundError('Build native feeder first: '+name)
        if name.endswith('.dll') and (target/name).exists():
            if hashlib.sha256((target/name).read_bytes()).digest()!=hashlib.sha256((source/name).read_bytes()).digest():
                raise ValueError('Shared SDK DLL differs: '+name+'. Build with the matching server SDK before deployment.')
    for name in files:shutil.copy2(source/name,target/name)
    shutil.copyfile(ROOT/'data'/'native-feeder.token',target/'native-feeder.token')
    result=subprocess.run([str(target/'FxCubicTOBFeeder.exe'),'/description'],cwd=target,timeout=15)
    if result.returncode:raise RuntimeError('MT5 feeder discovery failed')
    metadata=target/'FxCubicTOBFeeder.exe.description'
    if not metadata.is_file():raise RuntimeError('MT5 feeder description was not generated')
    print('Installed feeder and local token; module discovery passed.')


def start():
    if port_busy():raise RuntimeError('Port 8091 is occupied; use status or stop the existing router first')
    if not (ROOT/'config'/'router-runtime.json').exists():
        raise RuntimeError('Run setup-server.ps1 before starting')
    executable=Path(sys.executable).with_name('pythonw.exe')
    if not executable.exists():raise FileNotFoundError('Windows pythonw.exe is required')
    subprocess.Popen([str(executable),str(ROOT/'router'/'service.py')],cwd=ROOT,
                     creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    for _ in range(45):
        try:
            with urlopen('http://127.0.0.1:8091/health',timeout=1) as response:
                if response.status==200:
                    print('Router healthy: http://127.0.0.1:8091');return
        except OSError:pass
        time.sleep(1)
    raise RuntimeError('Startup timed out; check logs/router-service.log')


def stop():
    (ROOT/'data').mkdir(exist_ok=True)
    (ROOT/'data'/'router-service.stop').touch()
    for _ in range(35):
        if not (ROOT/'data'/'router-service.json').exists() and not port_busy():
            print('Router stopped. Disable the MT5 feeder during maintenance.');return
        time.sleep(1)
    raise RuntimeError('Router did not stop cleanly; inspect its processes before updating')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['configure','install-feeder','start','stop','status'])
    parser.add_argument('--datafeed-directory')
    args=parser.parse_args()
    if args.command=='configure':configure();print('Native runtime configured; token retained locally.')
    elif args.command=='install-feeder':
        if not args.datafeed_directory:parser.error('--datafeed-directory is required')
        configure();install_feeder(args.datafeed_directory)
    elif args.command=='start':start()
    elif args.command=='stop':stop()
    else:
        with urlopen('http://127.0.0.1:8091/health',timeout=4) as response:print(response.read().decode())


if __name__=='__main__':
    try:main()
    except Exception as error:
        print('ERROR: '+str(error),file=sys.stderr);sys.exit(1)
