from decimal import Decimal
from pathlib import Path
import tempfile
from types import SimpleNamespace as NS
import unittest

from router.arbitrage_risk import ArbitrageRiskMonitor
from router.connections import ConnectionSettings
from router.tests.test_arbitrage import config


class RiskTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.settings=ConnectionSettings(Path(self.temp.name)/'config.json')
        self.settings.save('arbitrage',{'revision':1,'config':config().model_dump(mode='json')})
        self.settings.credentials=lambda kind:{'server':'fake','login':1,'password':'not-real'}
        class API:
            EnPumpModes=NS(PUMP_MODE_SYMBOLS=512)
            contract=100
            def Connect(self,*args):return True
            def Disconnect(self):pass
            def UserRequest(self,login):return NS(Login=login,Group='USD')
            def GroupRequest(self,group):return NS(Currency='USD',CurrencyDigits=2)
            def SymbolRequest(self,*args):return NS(ContractSize=self.contract)
            def PositionRequestByLogins(self,logins):
                return [NS(Position=1,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=1000000,Profit='125.25',Storage='-1'),
                        NS(Position=2,Login=200,Symbol='GOLD',Action=1,VolumeExt=1000000,Profit='-100.10',Storage='-.5'),
                        NS(Position=3,Login=100,Symbol='OTHER',Action=0,VolumeExt=1000000,Profit='-999',Storage='-1')]
            def DealRequest(self,login,begin,end):
                assert begin.hour==0 and begin.utcoffset().total_seconds()==0
                if login==100:return [NS(Login=login,Deal=1,Action=0,Profit='-5',Commission='-.5',Storage='-.1',Fee='-.1'),
                                      NS(Login=login,Deal=2,Action=8,Profit='-.3',Commission='0',Storage='0',Fee='0')]
                return [NS(Login=login,Deal=3,Action=2,Profit='100000',Commission='0',Storage='0',Fee='0')]
        self.monitor=ArbitrageRiskMonitor(self.settings,NS(ManagerAPI=API))

    def tearDown(self):self.monitor._disconnect();self.temp.cleanup()

    def test_missing_connection_cannot_produce_a_valid_risk_snapshot(self):
        from unittest.mock import patch
        with patch('router.hedge_pnl.HedgePnLMonitor._sample',return_value={'status':'live','revision':1,'accounts':[]}):
            value=self.monitor._sample()
        self.assertFalse(value['valid'])
        self.assertEqual(value['status'],'unavailable')
        self.assertIn('connection',value['reason'])

    def test_daily_loss_includes_account_floating_and_costs_but_not_deposits(self):
        data=self.monitor._sample()
        self.assertEqual(Decimal(data['realized_today']),Decimal('-6'))
        self.assertEqual(Decimal(data['floating_net']),Decimal('-976.35'))
        self.assertEqual(Decimal(data['daily_loss']),Decimal('982.35'))
        self.assertEqual(Decimal(data['gross_units']),Decimal('2'))
        self.monitor._publish(data)
        self.assertTrue(self.monitor.snapshot()['valid'])

    def test_contract_or_configuration_change_cannot_reuse_risk_data(self):
        data=self.monitor._sample();self.monitor._publish(data)
        self.settings.save('arbitrage',{'revision':2,'config':config().model_dump(mode='json')})
        self.assertFalse(self.monitor.snapshot()['valid'])
        self.monitor.api.contract=50;self.monitor.contracts=None
        with self.assertRaisesRegex(ValueError,'contract sizes'):self.monitor._sample()
