import importlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from fastapi.testclient import TestClient
from pydantic import ValidationError
from router.engine import Engine, ConfigConflict
from router.operator_config import OperatorConfig, AccountPolicy, RiskPolicy, SymbolPolicy, readiness


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.url='sqlite:///'+str(Path(self.tmp.name)/'settings.db')
        self.engine=Engine(self.url)

    def tearDown(self):
        self.engine.db.dispose()
        self.tmp.cleanup()

    def test_defaults_exclude_every_account_and_symbol(self):
        state=self.engine.configuration()
        self.assertEqual(state['revision'],0)
        self.assertEqual(state['config']['accounts'],[])
        self.assertFalse(state['config']['symbol']['enabled'])

    def test_atomic_save_persists_and_stops_admission(self):
        config=OperatorConfig(accounts=[AccountPolicy(login='000123',label='Policy',enabled=True)]).model_dump(mode='json')
        result=self.engine.configure(0,config,'unit-operator')
        self.assertEqual(result['revision'],1)
        self.assertTrue(self.engine.snapshot()['killed'])
        self.engine.db.dispose()
        self.engine=Engine(self.url)
        restored=self.engine.configuration()
        self.assertEqual(restored['config']['accounts'][0]['login'],'123')
        self.assertEqual(restored['revision'],1)
        self.assertEqual(self.engine.snapshot()['audit'][0]['event'],'operator_settings_changed')

    def test_concurrent_revision_rejects_without_changing_settings(self):
        self.engine.configure(0,OperatorConfig().model_dump(mode='json'),'unit')
        config=OperatorConfig().model_dump(mode='json')
        config['symbol']['enabled']=True
        with self.assertRaises(ConfigConflict):self.engine.configure(0,config,'stale-unit')
        self.assertEqual(self.engine.configuration()['revision'],1)
        self.assertFalse(self.engine.configuration()['config']['symbol']['enabled'])
        self.assertEqual(len(self.engine.snapshot()['audit']),1)

    def test_invalid_limits_nonfinite_unknown_fields_and_duplicate_logins(self):
        cases=[dict(accounts=[dict(login='0')]),dict(accounts=[dict(login='123'),dict(login='00123')]),dict(risk=dict(max_order_lots='NaN')),dict(risk=dict(max_reject_rate='Infinity')),dict(risk=dict(leg_timeout_ms=0)),dict(risk=dict(max_order_lots='20',max_open_lots='10')),dict(accounts=[dict(login='123',max_order_lots='20',max_open_lots='10')]),dict(symbol=dict(buy_spot_side='buy',buy_future_side='buy')),dict(symbol=dict(min_basis='101',max_basis='100')),dict(risk=dict(trading_start_utc='23:00',trading_end_utc='01:00')),dict(risk=dict(trading_end_utc='25:00')),dict(live=True)]
        for values in cases:
            with self.subTest(values=values):
                with self.assertRaises(ValidationError):OperatorConfig.model_validate(values)

    def test_roll_requires_aware_ordered_endpoints(self):
        with self.assertRaises(ValidationError):SymbolPolicy(roll_start_utc='2026-12-01T20:00:00')
        with self.assertRaises(ValidationError):SymbolPolicy(roll_start_utc='2026-12-01T20:00:00',roll_end_utc='2026-12-01T21:00:00')
        value=SymbolPolicy(roll_start_utc='2026-12-01T20:00:00Z',roll_end_utc='2026-12-01T21:00:00Z')
        self.assertIsNotNone(value.roll_start_utc.utcoffset())

    def test_no_configuration_can_bypass_unverified_transport(self):
        config=OperatorConfig(accounts=[AccountPolicy(login='123',enabled=True)],symbol=SymbolPolicy(enabled=True)).model_dump(mode='json')
        state=readiness(dict(revision=1,config=config),dict(mt5=dict(status='connected'),bridge=dict(status='connected')),dict(receiving=True,crossed=False,mismatch=False),False)
        self.assertFalse(state['can_enable_trade'])
        self.assertEqual(state['effective_mode'],'read')
        self.assertEqual(state['blockers'],['Verified live execution and reconciliation'])

    def test_app_owned_quote_does_not_require_duplicate_hub_feed(self):
        config=OperatorConfig(accounts=[AccountPolicy(login='123',enabled=True)],symbol=SymbolPolicy(enabled=True)).model_dump(mode='json')
        connections=dict(mt5=dict(status='connected'),bridge=dict(status='connected'))
        for crossed,mismatch,expected in [(False,None,True),(False,False,True),(False,True,False),(True,None,False),(None,None,False)]:
            state=readiness(dict(revision=1,config=config),connections,dict(receiving=True,crossed=crossed,mismatch=mismatch),False)
            check=next(c for c in state['checks'] if c['name']=='Uncrossed synthetic quote')
            self.assertEqual(check['ok'],expected)
            self.assertFalse(state['can_enable_trade'])

    def test_read_mode_stops_admission_and_is_audited(self):
        self.engine.read_mode('unit')
        self.assertTrue(self.engine.snapshot()['killed'])
        self.assertEqual(self.engine.snapshot()['audit'][0]['event'],'operating_mode_changed')

    def test_operator_api_authorization_and_mode_enforcement(self):
        api=importlib.import_module('router.api')
        bridge=Mock();bridge.state.return_value=dict(status='connected');bridge.market_state.return_value=dict(receiving=True,crossed=False,mismatch=False)
        mt5=Mock();mt5.state.return_value=dict(status='connected')
        with patch.object(api,'engine',self.engine),patch.object(api,'bridge',bridge),patch.object(api,'mt5',mt5),patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'unit-operator','ROUTER_VIEWER_TOKEN':'unit-viewer'}):
            client=TestClient(api.app)
            config=OperatorConfig().model_dump(mode='json')
            for headers,status in [({},401),({'Authorization':'Bearer unit-viewer'},403)]:
                self.assertEqual(client.post('/api/operator/settings',json=dict(revision=0,config=config),headers=headers).status_code,status)
                self.assertEqual(client.post('/api/operator/mode',json=dict(mode='trade'),headers=headers).status_code,status)
            headers={'Authorization':'Bearer unit-operator'}
            self.assertEqual(client.post('/api/operator/settings',json=dict(revision=0,config=config),headers=headers).status_code,200)
            self.assertEqual(client.post('/api/operator/settings',json=dict(revision=0,config=config),headers=headers).status_code,409)
            self.assertEqual(client.post('/api/operator/mode',json=dict(mode='trade'),headers=headers).status_code,409)
            self.assertEqual(client.post('/api/operator/mode',json=dict(mode='read'),headers=headers).status_code,200)
            self.assertTrue(self.engine.snapshot()['killed'])
            self.assertTrue(any(row['event']=='trade_mode_refused' for row in self.engine.snapshot()['audit']))
            self.assertEqual(client.get('/api/operator/settings',headers={'Authorization':'Bearer unit-viewer'}).status_code,200)

if __name__=='__main__':unittest.main()
