"""Repeatable 200-pair/400-client-request burst against an isolated fake broker."""
import json,os,sys,tempfile,unittest
from pathlib import Path
from router.tests.run_full_suite import NoLiveSDK

def run():
    root=Path(__file__).resolve().parents[2];target=root/'data/test-reports/hft-burst.json'
    target.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='hft-burst-') as temporary:
        path=Path(temporary)
        os.environ.update(ROUTER_DATABASE_URL='sqlite:///'+str(path/'engine.db'),ROUTER_CONNECTIONS_PATH=str(path/'settings.json'),ROUTER_MANUAL_LIVE_DATABASE=str(path/'manual.db'),ROUTER_ARBITRAGE_DATABASE=str(path/'arb.db'),FXC_STRESS_PAIRS='200',FXC_STRESS_TIMING='1')
        sys.meta_path.insert(0,NoLiveSDK())
        from router.tests.test_hft_recovery import HftRecoveryTests
        case=HftRecoveryTests('test_rapid_burst_backlog_is_drained_without_missing_parent')
        with target.with_suffix('.log').open('w') as log:result=unittest.TextTestRunner(stream=log,verbosity=2).run(unittest.TestSuite([case]))
        report=dict(getattr(case,'stress_report',{}),tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),details=[str(trace) for _,trace in result.failures+result.errors])
        target.write_text(json.dumps(report,indent=2));print(json.dumps(report))
        return 0 if result.wasSuccessful() else 1

if __name__=='__main__':raise SystemExit(run())
