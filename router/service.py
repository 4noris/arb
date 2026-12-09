"""Single-instance Windows watchdog; uses current user's encrypted settings."""
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import secrets
import subprocess
import sys
import threading
import time
from urllib.request import urlopen
if __package__:
    from router.log_retention import prune_daily_logs
else:
    from log_retention import prune_daily_logs

ROOT=Path(__file__).resolve().parents[1]
PID_FILE=ROOT/'data'/'router-service.json'
STOP_FILE=ROOT/'data'/'router-service.stop'


def runtime_environment():
    env=dict(os.environ)
    # MT5's optional numerical dependencies otherwise reserve hundreds of MB
    # for idle BLAS threads. These I/O workers do no parallel matrix algebra.
    for name in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
        env[name]='1'
    path=ROOT/'config'/'router-runtime.json'
    if path.exists():
        config=json.loads(path.read_text(encoding='utf-8'))
        env.setdefault('ROUTER_TICK_TRANSPORT',config.get('tick_transport','manager'))
    if env.get('ROUTER_TICK_TRANSPORT','manager') not in ('manager','native'):
        raise ValueError('Invalid tick transport in runtime configuration')
    return env


def acquire_lock():
    import msvcrt
    path=ROOT/'data'/'router-service.lock'
    path.parent.mkdir(exist_ok=True)
    handle=path.open('a+b')
    if path.stat().st_size==0:handle.write(b'0');handle.flush()
    handle.seek(0)
    try:msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
    except OSError:handle.close();return None
    return handle


def healthy():
    try:
        with urlopen('http://127.0.0.1:8091/health',timeout=4) as response:
            return response.status==200
    except Exception:return False


def run():
    (ROOT/'logs').mkdir(exist_ok=True)
    lock=acquire_lock()
    if lock is None:return
    STOP_FILE.unlink(missing_ok=True)
    logger=logging.getLogger('router-service')
    logger.setLevel(logging.INFO)
    handler=RotatingFileHandler(ROOT/'logs'/'router-service.log',maxBytes=5*1024*1024,backupCount=3,encoding='utf-8')
    handler.setFormatter(logging.Formatter('%(asctime)s %(message)s'))
    logger.addHandler(handler)
    delay=1
    child=None
    next_prune=0
    try:
        while not STOP_FILE.exists():
            env=runtime_environment()
            env.setdefault('ROUTER_OPERATOR_TOKEN',secrets.token_urlsafe(32))
            env.setdefault('ROUTER_VIEWER_TOKEN',secrets.token_urlsafe(32))
            if env.get('ROUTER_TICK_TRANSPORT')=='native':
                token_path=ROOT/'data'/'native-feeder.token'
                if not token_path.exists():token_path.write_text(secrets.token_urlsafe(32),encoding='utf-8')
                env['ROUTER_FEEDER_TOKEN']=token_path.read_text(encoding='utf-8').strip()
            # pythonw has no console; subprocess uses python for readable diagnostics.
            executable=Path(sys.executable).with_name('python.exe')
            command=[str(executable),'-m','uvicorn','router.api:app','--host','127.0.0.1','--port','8091','--no-access-log']
            child=subprocess.Popen(command,cwd=ROOT,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
                text=True,encoding='utf-8',errors='replace',creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            PID_FILE.write_text(json.dumps({'supervisor_pid':os.getpid(),'backend_pid':child.pid,'started_at':time.time()}),encoding='utf-8')
            logger.info('Backend started pid=%s',child.pid)
            def capture(proc):
                try:
                    for line in proc.stdout:logger.info('backend: %s',line.rstrip())
                except Exception:pass
            threading.Thread(target=capture,args=(child,),daemon=True).start()
            started=time.monotonic()
            failures=0
            while child.poll() is None and not STOP_FILE.exists():
                if time.monotonic()>=next_prune:
                    removed=prune_daily_logs(ROOT/'logs')
                    if removed:logger.info('Removed %s expired SDK diagnostic logs (7-day retention)',removed)
                    next_prune=time.monotonic()+3600
                # First check immediately; allow startup grace before restart decisions.
                if healthy():failures=0
                elif time.monotonic()-started>45:failures+=1
                if failures>=3:
                    logger.error('Backend health failed three consecutive checks; restarting')
                    child.kill()
                    break
                for _ in range(10):
                    if child.poll() is not None or STOP_FILE.exists():break
                    time.sleep(.5)
            if child.poll() is None:
                child.terminate()
                try:child.wait(timeout=10)
                except subprocess.TimeoutExpired:child.kill()
            child.wait(timeout=10)
            logger.info('Backend exited code=%s',child.returncode)
            if STOP_FILE.exists():break
            if time.monotonic()-started>60:delay=1
            logger.info('Restarting backend after %s seconds',delay)
            for _ in range(delay*2):
                if STOP_FILE.exists():break
                time.sleep(.5)
            delay=min(delay*2,30)
    finally:
        if child and child.poll() is None:
            child.terminate()
            try:child.wait(timeout=10)
            except subprocess.TimeoutExpired:child.kill()
        logger.info('Supervisor stopped')
        PID_FILE.unlink(missing_ok=True)
        lock.close()


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='stop':
        STOP_FILE.parent.mkdir(exist_ok=True)
        STOP_FILE.touch()
        print('Shutdown requested. Autostart remains enabled for the next Windows sign-in.')
    else:run()
