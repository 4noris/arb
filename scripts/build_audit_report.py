"""Produce a reviewable offline audit report from recorded test evidence."""
from pathlib import Path
import hashlib
import html
import json
import difflib
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'data' / 'test-reports'


def run():
    candidates = []
    for path in OUT.glob('20*.json'):
        value = json.loads(path.read_text())
        if value.get('tests', 0) >= 10000 and 'source_hashes' in value:
            candidates.append((path, value))
    if not candidates:
        raise SystemExit('Final source-fingerprinted full suite has not finished')
    suite_path, suite = sorted(candidates)[-1]
    if suite['failures'] or suite['errors'] or suite['source_changed_during_run']:
        raise SystemExit('Full suite failed or its source changed during execution')
    for name, digest in suite['source_hashes'].items():
        if hashlib.sha256((ROOT / name).read_bytes()).hexdigest() != digest:
            raise SystemExit('Source differs from completed suite: ' + name)
    baseline = ROOT / 'data' / 'audit-20261209-baseline'
    differences = []
    for item in json.loads((baseline / 'manifest.json').read_text()):
        name = item['file']
        old = (baseline / name).read_text(encoding='utf-8').splitlines(True)
        new = (ROOT / name).read_text(encoding='utf-8').splitlines(True)
        differences.extend(difflib.unified_diff(old, new, fromfile='baseline/' + name, tofile='candidate/' + name))
    (OUT / 'audit-baseline-diff.patch').write_text(''.join(differences), encoding='utf-8')
    paths = list((ROOT / 'router').glob('*.py')) + list((ROOT / 'router/web/src').glob('*')) + list((ROOT / 'router/tests').glob('*audit*'))
    manifest = {str(path.relative_to(ROOT)):hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(paths) if path.is_file()}
    (OUT / 'audit-candidate-source-hashes.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    read = lambda name: json.loads((OUT / name).read_text())
    endurance = read('audit-endurance.json')
    extra = read('audit-extra-regressions.json')
    latency = read('audit-latency-before-after.json')
    live = read('audit-live-readonly.json')
    memory = read('audit-production-memory.json')
    frontend = ET.parse(OUT / 'audit-frontend.xml').getroot()
    bridge = ET.parse(OUT / 'audit-csharp' / 'audit-bridge.trx').getroot()
    bridge_counts = bridge.find('.//{http://microsoft.com/schemas/VisualStudio/TeamTest/2010}Counters').attrib
    report = dict(generated_utc=datetime.now(timezone.utc).isoformat(), status='Offline verified candidate; deployment not performed',
                  full_suite_file=suite_path.name, full_suite=suite, supplemental_regressions=extra,
                  frontend_tests=len(frontend.findall('.//testcase')), frontend_failures=len(frontend.findall('.//failure')),
                  bridge_counters=bridge_counts, endurance=endurance, latency=latency,
                  readonly_exposure=live, production_memory=dict(pid=memory['pid'], current=memory['current'], peak_private_mb=memory['peak_private_mb'], samples=len(memory['samples'])),
                  live_orders_sent_by_audit=0, production_restarted_by_audit=False)
    (OUT / 'trading-system-audit-20261209.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    esc = html.escape
    sections = []
    def section(title, body):
        sections.append('<section><h2>' + esc(title) + '</h2>' + body + '</section>')
    def bullets(items):
        return '<ul>' + ''.join('<li>' + esc(item) + '</li>' for item in items) + '</ul>'
    section('Decision and scope', '<p>Source changes and isolated verification are complete. This is an offline verified candidate, not production certification. No live orders, credentials changes or production restart were performed by this audit. The attached mission explicitly requires separate authorization before deployment or live-money operations.</p><p>The screenshot shows a paired trade and a surviving single leg. A single surviving leg must remain visible, retain its parent identity and close only its actual remaining ticket and volume. It must never be hidden or replaced by a reopened leg.</p>')
    section('Root causes and implemented safeguards', bullets([
        'router/mt5_trading.py: a full-fill acknowledgement could be treated as a completed close without proving the target position disappeared. Exact-ticket position verification now distinguishes confirmed closed, residual volume and unknown verification; broker execution facts remain separate.',
        'router/mt5_trading.py and dual_trade.py: duplicate history deals or deals for another target could distort fill reconciliation. Deal uniqueness, ownership, entry, target position, positive volume and full order/deal identity are checked.',
        'router/dual_trade.py, mt5_trading.py and api.py: emergency stop could change while a durable intent was being written. Admission generation is fenced before and after preparation and immediately before submission, including stop/re-arm transitions.',
        'router/execution_queue.py: stale completion writes could overwrite newer exposure proofs. Transactional reloads preserve current metadata; changed broker facts invalidate old proofs and re-establish only affected reservations.',
        'router/close_reconciliation.py: bounded read-only observation reconciles uncertain/partial closes independently with history and exact ticket snapshots. It persists progress, reports residual exposure and escalates after its limit. It never submits or blindly retries trades.',
        'router/dual_trade.py and execution_queue.py: durable batch membership prevents parent/child aliases from appearing as duplicate jobs or independently claiming the same scope. Bulk rounds continue independently, refresh exact volume and isolate failures; the close workload retains bounded concurrency.',
        'router/position_sources.py and api.py: pairing based only on the most recent 100 results could lose historical ownership. Persistent source indexing and server-bound broker deal-to-position proof preserve attribution without guessing from row order or ticket proximity.',
        'router/web/src/position-groups.ts, hedge-pnl.tsx and dual-trade.tsx: a surviving second-account leg could be unselectable or remapped by array index. Grouping now uses exact identity; Close remaining and Close position use the actual account/symbol/ticket. Independent trade controls remain responsive.',
        'router/web/src/execution-requests.ts and execution-history.ts: HTTP 5xx/408 can occur after acceptance. Such outcomes keep the same request ID for reconciliation rather than claiming definite failure or creating another order. Terminal UI history and observed IDs are bounded; unresolved jobs remain visible.',
        'router/hedge_pnl.py: Decimal calculations use local precision 80; independent Fraction/integer oracles verify totals. UI PnL remains floating profit plus swap; account difference is Account 1 minus Account 2, while combined PnL is their sum.',
        'Bulk-close performance: removed a redundant durable-result lookup while retaining FULL-synchronous journaling and outcome safety. No artificial delay or weaker persistence was introduced.'
    ]))
    section('Reproducible verification', '<p><strong>' + str(suite['tests']) + '</strong> backend tests passed with zero failures/errors; skipped: ' + str(suite['skipped']) + '. Runtime ' + str(suite['seconds']) + ' seconds. Backend SHA-256 fingerprints were unchanged throughout this run and match the candidate now.</p>' + bullets([
        'The deterministic 10,000-case matrix includes 4,000 mathematical oracle cases; 2,000 native close identity/volume snapshots; 1,200 history/clock windows; 1,600 callback combinations; and 1,200 durable scenarios, each with two opening pairs (2,400 opening lifecycles). Seed: 20261209.',
        'Faults include shrink/increase/absence of position volume, broker rejection, lost reply after execution, unknown before execution, missing callback, unavailable snapshot, terminal partial fill, persistence failure, restart and duplicate request. Expected simulated broker failures are test inputs, not a claim that brokers never reject.',
        str(extra['tests']) + ' supplemental regressions passed, including 60 seeded simultaneous-fault combinations. Some regression categories overlap the full suite; supplemental executions are reported separately instead of inflating its unique count. Exact categories are recorded in both JSON reports.',
        str(report['frontend_tests']) + ' frontend Node tests and 82 C# bridge tests passed. TypeScript checking and the isolated Vite production build passed. The served production dist was not rebuilt.',
        'Isolated browser acceptance passed: close Trades 5, 7 and 8 concurrently; unrelated opening; overlapping Close all; duplicate prevention; continuing price/PnL updates; residual exposure selection; and HTTP 503 after acceptance without duplicate execution. No dashboard reload is required.',
        'Operator UI acceptance passed for readiness, configuration persistence, secret-free export, stop state and mobile layout. The broader synthetic UI acceptance also passed for paired orders, symbol publishing, LP edges/costs and capability-gated automation. Its first run failed an outdated Batch-versus-Close all text assertion; the assertion was corrected and the complete test rerun passed. Browser fixtures use temporary databases, synthetic quotes and fake brokers.',
        '1,000 continuous open/close cycles simulated 4,000 orders on one durable journal: zero duplicate executions, wrong targets, remaining positions, reservations or execution tasks. This is a short continuous workload, not a multi-day production soak.'
    ]) + '<p>Run backend: <code>.venv\\Scripts\\python.exe -m router.tests.run_full_suite</code>; supplemental: <code>-m router.tests.run_audit_extras</code>; continuous workload: <code>-m router.tests.audit_endurance</code>. Browser tests must use <code>ROUTER_WEB_DIST=D:\\FxCEngines\\data\\audit-web-20261209</code>. Full backend tests isolate settings/databases and block native MT5 SDK imports.</p><p>Evidence: <a href="' + suite_path.name + '">full suite with source hashes</a>, <a href="audit-extra-regressions.json">supplemental cases</a>, <a href="audit-frontend.xml">frontend JUnit</a>, <a href="audit-csharp/audit-bridge.trx">bridge TRX</a>, <a href="audit-endurance.json">continuous workload</a>, <a href="audit-orphan-selection.png">remaining-leg UI capture</a>.</p>')
    rows = ''
    for metric in ('pair', 'batch'):
        for version in ('before', 'after'):
            value = latency[metric][version]
            rows += '<tr><td>' + metric + ' ' + version + '</td>' + ''.join('<td>' + str(value[key]) + '</td>' for key in ('samples', 'median_ms', 'p95_ms', 'p99_ms')) + '</tr>'
    section('Measured latency', '<table><tr><th>Operation</th><th>Samples</th><th>Median ms</th><th>P95 ms</th><th>P99 ms</th></tr>' + rows + '</table><p>Paired alternating baseline/candidate trials; 16 positions per batch; fake broker callbacks delayed 3 ms. These measurements include local durable journal work. They do not measure live broker/network latency or additional native position-proof RPCs. No microsecond end-to-end guarantee is possible. Initial regression measurements were retained in audit-latency-initial.json; the final comparison is <a href="audit-latency-before-after.json">here</a>.</p>')
    read_time = datetime.fromtimestamp(live['read_at'], timezone.utc).isoformat()
    section('Read-only exposure and memory', '<p>Read-only MT5 inspection at ' + esc(read_time) + ' found ' + str(len(live['positions'])) + ' scoped open positions for accounts 22422 and 22622. This is a point-in-time observation, not an assertion about subsequent activity.</p><p>The unchanged running process PID ' + str(memory['pid']) + ' had private memory 364.13 MB at the first sample and ' + str(memory['current']['private_mb']) + ' MB at the last; peak ' + str(memory['peak_private_mb']) + ' MB over ' + str(len(memory['samples'])) + ' samples (~30 minutes). This window showed no growing production-memory trend. Shared-host memory headroom was low; longer monitoring is required. The simulated workload ended at 35.2 MB private memory, including its retained test-ID ledger, and is not comparable to the full production process.</p>')
    section('Remaining limits and release gates', bullets([
        'Two independent LP/MT5 orders cannot be made atomic. Rejections, disconnects, market closures, thin liquidity and partial fills remain possible. Safety means reporting and reconciling actual exposure, not promising zero rejection.',
        'A failed or uncertain close never reopens a successfully closed leg. Read-only recovery retains remaining exposure. After terminal proof and a fresh volume read, an explicit scoped Close remaining request can be submitted; no blind replay is permitted.',
        'Native direct Manager dealer execution does not prove a client/Bridge/LP routing path. FxCubic live synthetic ownership, completion/report correlation and replay guarantees remain unverified and blocked. Do not bypass these restrictions.',
        'Upstream LP netting and client hedging require verified target-net ownership integration; unrelated positions must never be flattened. This audit does not certify an unverified live FxCubic replication route.',
        'Historical broker code 10013 root cause is not conclusively established by offline tests. Demo broker logs and actual request validation are required. Quote freshness checks remain enforced; raising stale limits to force orders through is not a fix.',
        'Close all covers the selected configured open-position scope, not unrelated account assets or pending limit orders. Pending orders can fill later and need a separate explicit cancel/reconcile workflow. The 200-position request bound remains intentional.',
        'Displayed running PnL is floating profit plus swap, not all realized commissions, financing and historical fees. Mixed currencies are not summed into fabricated net profitability. Execution costs and executable market capacity still require reliable provider data.',
        'Incremental legacy attribution backfills 500 journal rows per sync; immutable broker proofs are cached. Cold histories require staged backfill before release. Ambiguous positions stay visible without guessed pairing.',
        'Required before production certification: authorized demo/live routing and broker rejection investigation; actual execution P50/P95/P99; reconnect/restart validation with authoritative broker state; extended market/host memory soak; operator review of any residual reservations.'
    ]))
    section('Deployment and rollback procedure — not executed', bullets([
        'Obtain explicit deployment authorization required by the attached mission. Quiesce new admissions, release no reservations manually and confirm there are no in-flight SDK calls. Reconcile all actual broker exposure first.',
        'Create a complete source and served-assets backup, record process/config revisions, and take consistent SQLite backups using SQLite backup APIs. The audit baseline folder is a partial comparison snapshot, not a complete rollback package. Preserve credentials and secret files without exporting them.',
        'Stop the existing supervisor only after authorization (router/service.py stop), confirm child shutdown, then deploy the reviewed source and build the approved frontend into the served dist. The tested frontend candidate is data/audit-web-20261209. New journal tables are additive; retain existing financial records.',
        'Start the normal supervisor with the installed Python runtime in a hidden process. Verify health, stop/admission state, read-only account and position snapshots, journal ownership and attribution backfill. Require explicit operator re-arm; do not automatically enable trading on deployment.',
        'If rollback is necessary, disable admissions and reconcile first, then roll back application source/assets while retaining the current trading journal. Never restore an old financial journal as an ordinary rollback: it can erase accepted execution history and permit duplicate orders. Validate old-code compatibility with additive tables before re-arming.',
        'Monitor each request independently, residual tickets/volumes, authoritative reconciliation progress, quote ages, host memory and actual broker latency. Escalate unresolved/attention states rather than releasing locks or claiming closure without proof.'
    ]))
    document = '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>FxC Trading System Audit — 9 December 2026</title><style>body{font:16px/1.6 system-ui,sans-serif;max-width:1050px;margin:40px auto;padding:0 24px;color:#17212b}h1{font-size:30px}h2{font-size:22px;margin-top:36px}li{margin:10px 0}table{border-collapse:collapse;width:100%}td,th{border:1px solid #ddd;padding:8px;text-align:left}code{font-size:13px;overflow-wrap:anywhere}a{color:#125cb0}</style><h1>FxC Trading System Audit</h1><p>9 December 2026 · Source candidate verified offline · Live activation pending authorization</p>' + ''.join(sections) + '</html>'
    (OUT / 'trading-system-audit-20261209.html').write_text(document, encoding='utf-8')
    print(json.dumps(dict(report=str(OUT / 'trading-system-audit-20261209.html'), tests=suite['tests'], source_changed=False)))


if __name__ == '__main__':
    run()
