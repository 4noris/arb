"""Run all unit/matrix tests with isolated runtime paths and write a JSON report."""
import importlib.abc
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from collections import Counter
from datetime import datetime,timezone


class NoLiveSDK(importlib.abc.MetaPathFinder):
    def find_spec(self,fullname,path=None,target=None):
        if fullname=='MT5Manager' or fullname.startswith('MT5Manager.'):
            raise ImportError('Live MT5 SDK is deliberately unavailable during isolated tests')


class RecordedResult(unittest.TextTestResult):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs);self.categories=Counter()
    def startTest(self,test):
        self.categories[test.__class__.__module__+'.'+test.__class__.__name__]+=1
        super().startTest(test)


def run(exclude=()):
    root=Path(__file__).resolve().parents[2]
    source_hashes={str(path.relative_to(root)):hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted((root/'router').glob('*.py'))}
    reports=root/'data'/'test-reports';reports.mkdir(parents=True,exist_ok=True)
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    with tempfile.TemporaryDirectory(prefix='fxc-isolated-suite-') as tmp:
        sandbox=Path(tmp)
        os.environ.update(ROUTER_DATABASE_URL='sqlite:///'+str(sandbox/'router.db'),
                          ROUTER_CONNECTIONS_PATH=str(sandbox/'empty-settings.json'),
                          ROUTER_MANUAL_LIVE_DATABASE=str(sandbox/'manual.db'),
                          ROUTER_ARBITRAGE_DATABASE=str(sandbox/'arbitrage.db'),
                          OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',MKL_NUM_THREADS='1')
        sys.meta_path.insert(0,NoLiveSDK())
        names=['router.tests.'+path.stem for path in sorted((root/'router'/'tests').glob('test_*.py')) if path.stem not in exclude]
        suite=unittest.defaultTestLoader.loadTestsFromNames(names)
        started=time.monotonic()
        with (reports/(stamp+'.log')).open('w',encoding='utf-8') as log:
            result=unittest.TextTestRunner(stream=log,verbosity=2,resultclass=RecordedResult).run(suite)
        report=dict(timestamp_utc=stamp,source_hashes=source_hashes,source_changed_during_run=any(hashlib.sha256((root/name).read_bytes()).hexdigest()!=digest for name,digest in source_hashes.items()),excluded_modules=list(exclude),tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),skipped=len(result.skipped),
                    seconds=round(time.monotonic()-started,3),categories=dict(result.categories),
                    failure_details=[dict(test=test.id(),traceback=trace) for test,trace in result.failures+result.errors],
                    isolation='Temporary settings/databases; native MT5 SDK import blocked; no live orders')
        target=reports/(stamp+'.json');target.write_text(json.dumps(report,indent=2),encoding='utf-8')
        print(json.dumps({key:report[key] for key in ('tests','failures','errors','skipped','seconds')}))
        print('Report:',target)
        # Release SQLite pools before Windows temporary-directory cleanup.
        for name in ('router.api',):
            module=sys.modules.get(name)
            if module and hasattr(module,'engine'):module.engine.db.dispose()
        return 0 if result.wasSuccessful() else 1


if __name__=='__main__':
    import sys
    raise SystemExit(run(('test_audit_matrix',) if '--exclude-audit-matrix' in sys.argv else ()))
