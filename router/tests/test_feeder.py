from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, patch

from router.feeder import export_ticks
from router.log_retention import prune_daily_logs
from router.mt5_bridge import MT5Bridge
from router.synthetic import SyntheticBook, SyntheticDefinition, PriceSource


class NativeFeederTests(unittest.TestCase):
    def setUp(self):
        self.now=1795130000.0
        definition=SyntheticDefinition(name='TEST',bid=PriceSource(provider='LP',symbol='GOLD'),
            ask=PriceSource(provider='LP',symbol='GOLD',field='ask'),
            subscribed=True,publish_to_mt5=True).model_dump(mode='json')
        self.book=SyntheticBook(dict(revision=0,definitions=[definition]),clock=lambda:self.now,monotonic=lambda:self.now)
        self.book.ingest(dict(type='price',feed='providerPrices',provider='LP',symbol='GOLD',bid='100',ask='101',
            source_time=datetime.fromtimestamp(self.now,timezone.utc).isoformat()))
        with patch.dict('os.environ',{'ROUTER_TICK_TRANSPORT':'native'}):
            self.mt5=MT5Bridge(None,self.book)
        self.mt5.set_server_clock(1795130000000,self.now,self.now)
        self.mt5.update(status='connected')
        self.api=Mock()
        self.api.SymbolRequest.return_value=SimpleNamespace(Digits=2,Symbol='TEST')
        self.mt5.publish_latest(self.api,Mock(),True)

    def test_native_transport_never_calls_manager_tickadd(self):
        self.api.TickAdd.assert_not_called()
        self.assertIn('native feeder',self.mt5.publisher_state()['TEST']['status'])

    def test_export_deduplicates_by_source_not_request_clock(self):
        first=export_ticks(self.book,self.mt5,True)[0]
        self.now+=.05
        second=export_ticks(self.book,self.mt5,True)[0]
        self.assertEqual(first['id'],second['id'])
        self.assertGreater(second['datetime_msc'],first['datetime_msc'])
        self.assertLess(second['valid_for_ms'],first['valid_for_ms'])

    def test_disconnected_expired_and_missing_metadata_do_not_export(self):
        self.assertEqual(export_ticks(self.book,self.mt5,False),[])
        self.mt5.specs.clear()
        self.assertEqual(export_ticks(self.book,self.mt5,True),[])
        self.mt5.specs['TEST']=SimpleNamespace(Digits=2)
        self.now+=3
        self.assertEqual(export_ticks(self.book,self.mt5,True),[])

    def test_rounding_to_locked_quote_is_rejected(self):
        self.mt5.specs['TEST']=SimpleNamespace(Digits=-1)
        self.assertEqual(export_ticks(self.book,self.mt5,True),[])

    def test_unknown_transport_fails_at_startup(self):
        with patch.dict('os.environ',{'ROUTER_TICK_TRANSPORT':'typo'}):
            with self.assertRaises(ValueError):MT5Bridge(None,self.book)


class LogRetentionTests(unittest.TestCase):
    def test_only_expired_daily_diagnostics_removed(self):
        with tempfile.TemporaryDirectory() as folder:
            for name in ('20261119.log','20261120.log','20261126.log','router-service.log','audit.log','20269999.log'):
                (Path(folder)/name).write_text('fixture')
            self.assertEqual(prune_daily_logs(folder,today=date(2026,11,26)),1)
            self.assertFalse((Path(folder)/'20261119.log').exists())
            self.assertEqual(len(list(Path(folder).iterdir())),5)
