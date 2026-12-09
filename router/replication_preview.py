"""Dashboard adapter for the offline C# replication harness. Never connects to an LP."""
import json
import subprocess
import threading
import uuid
from pathlib import Path
from typing import Literal
from decimal import Decimal
from pydantic import BaseModel, Field, ConfigDict


class ReplicationPreview(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(min_length=1, max_length=100)
    side: Literal['Buy', 'Sell'] = 'Buy'
    lots: Decimal = Field(default=Decimal('0.01'), gt=0, le=10, decimal_places=2)
    spot_source: Literal['bid', 'ask'] = 'bid'
    test_close: bool = False
    close_of: uuid.UUID | None = None
    scenario: Literal['filled', 'reject-lp2', 'partial-lp2', 'timeout-lp2', 'reject-close-lp2'] = 'filled'
    request_id: uuid.UUID


class ReplicationPreviewRunner:
    def __init__(self, root, storage_root=None):
        self.root = Path(root)
        self.storage_root = Path(storage_root) if storage_root else self.root / "data/replication-previews"
        self.lock = threading.Lock()
        self.active = set()

    def run(self, item, registry):
        definition = next((d for d in registry['definitions'] if d['name'] == item.symbol), None)
        if not definition:
            raise ValueError('Synthetic symbol no longer exists')
        identity = str(item.request_id)
        executable = self.root / 'bridge/Bridge.Service/bin/Release/net48/Bridge.Service.exe'
        if not executable.is_file():
            raise ValueError('Build the C# bridge before running validation')
        payload = item.model_dump(mode='json')
        directory = self.storage_root / identity
        with self.lock:
            if identity in self.active:
                raise ValueError('This validation is already running; keep its request ID')
            if directory.exists():
                if json.loads((directory / 'request.json').read_text()) != payload:
                    raise ValueError('Request ID already belongs to another validation')
                if (directory / 'report.json').exists():
                    return json.loads((directory / 'report.json').read_text())
                raise ValueError('Validation outcome unavailable; inspect this request in logs before retrying')
            if len(self.active) >= 4:
                raise ValueError('Four validations are already running')
            directory.mkdir(parents=True)
            (directory / 'request.json').write_text(json.dumps(payload))
            self.active.add(identity)
        try:
            config = json.loads((self.root / 'bridge/examples/replication.json').read_text())
            config['symbol'] = item.symbol
            for key, source in [('spot', item.spot_source), ('future', 'ask' if item.spot_source == 'bid' else 'bid')]:
                mapping = definition[source]
                if not mapping['provider'] or not mapping['symbol']:
                    raise ValueError('Configure both symbol sources first')
                config[key].update(provider=mapping['provider'], symbol=mapping['symbol'])
            if config['spot']['provider'] == config['future']['provider']:
                raise ValueError('Replication requires two different LPs')
            # Contract specs and quotes remain explicit simulation fixtures.
            # Do not infer verified venue specifications from provider names.
            config['killFile'] = str(directory / 'STOP')
            (directory / 'config.json').write_text(json.dumps(config))
            open_id = identity
            if item.close_of:
                previous_dir = self.storage_root / str(item.close_of)
                if not item.test_close or not (previous_dir/'report.json').exists():
                    raise ValueError('Select an existing simulated pair to close')
                previous = json.loads((previous_dir/'request.json').read_text())
                previous_report = json.loads((previous_dir/'report.json').read_text())
                previous_config = json.loads((previous_dir/'config.json').read_text())
                if previous.get('close_of') or previous.get('test_close') or previous_report['parents'][0]['State'] != 'Done':
                    raise ValueError('Only a fully opened simulated pair can be close-tested')
                if any(previous[key] != payload[key] for key in ('symbol','side','lots','spot_source')) or any(previous_config[key] != config[key] for key in ('spot','future')):
                    raise ValueError('Original simulated pair identity or mappings changed')
                open_id = str(item.close_of)
            opening = dict(Id=open_id, Account='SIM-CLIENT', Symbol=item.symbol, Side=item.side, Lots=str(item.lots))
            orders = [opening]
            if item.test_close:
                orders.append(dict(Id=identity+'-close', Account='SIM-CLIENT', Symbol=item.symbol,
                                   Side='Sell' if item.side == 'Buy' else 'Buy', Lots=str(item.lots), CloseOf=open_id))
            (directory / 'orders.json').write_text(json.dumps(orders))
            command = [str(executable), '--config', str(directory/'config.json'), '--paper', '--once',
                       '--input', str(directory/'orders.json'), '--scenario', item.scenario,
                       '--journal', str(directory/'journal.db'), '--report', str(directory/'engine.json'),
                       '--log', str(directory/'audit-.json')]
            try:
                process = subprocess.run(command, cwd=self.root/'bridge', capture_output=True, text=True,
                                         timeout=30, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
            except subprocess.TimeoutExpired as error:
                raise ValueError('Offline validation timed out; retain the request ID for inspection') from error
            if process.returncode not in (0, 2) or not (directory/'engine.json').exists():
                raise ValueError('Offline validation failed: '+process.stderr.strip()[:400])
            result = json.loads((directory/'engine.json').read_text())
            if result.get('live_supported') is not False or result.get('client_confirmed') is not False:
                raise ValueError('Unexpected execution mode; report refused')
            result.update(request_id=identity, exit_code=process.returncode, simulated=True,
                          contract_specs='Simulation fixture; verify actual LP specifications before live use')
            temporary = directory / 'report.tmp'
            temporary.write_text(json.dumps(result))
            temporary.replace(directory / 'report.json')
            return result
        finally:
            with self.lock:
                self.active.discard(identity)
