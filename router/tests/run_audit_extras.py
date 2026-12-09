import json,os,tempfile,time,unittest,sys
from pathlib import Path
from router.tests.run_full_suite import NoLiveSDK,RecordedResult
ROOT=Path(__file__).resolve().parents[2]
def run():
 with tempfile.TemporaryDirectory(prefix='audit-extras-') as tmp:
  root=Path(tmp);os.environ.update(ROUTER_DATABASE_URL='sqlite:///'+str(root/'engine.db'),ROUTER_CONNECTIONS_PATH=str(root/'settings.json'),ROUTER_MANUAL_LIVE_DATABASE=str(root/'manual.db'),ROUTER_ARBITRAGE_DATABASE=str(root/'arb.db'))
  sys.meta_path.insert(0,NoLiveSDK())
  names=['router.tests.test_audit_combined_faults','router.tests.test_position_sources','router.tests.test_audit_regressions','router.tests.test_close_reconciliation']
  suite=unittest.defaultTestLoader.loadTestsFromNames(names);started=time.perf_counter()
  log=ROOT/'data/test-reports/audit-extra-regressions.log'
  with log.open('w') as stream:result=unittest.TextTestRunner(stream=stream,verbosity=2,resultclass=RecordedResult).run(suite)
  report=dict(tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),skipped=len(result.skipped),seconds=round(time.perf_counter()-started,3),categories=dict(result.categories),details=[dict(test=t.id(),traceback=trace) for t,trace in result.failures+result.errors],live_sdk_blocked=True)
  (ROOT/'data/test-reports/audit-extra-regressions.json').write_text(json.dumps(report,indent=2))
  print(json.dumps({k:v for k,v in report.items() if k not in ('details','categories')}))
  module=sys.modules.get('router.api')
  if module:module.engine.db.dispose()
  return 0 if result.wasSuccessful() else 1
if __name__=='__main__':raise SystemExit(run())
