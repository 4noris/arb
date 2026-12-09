import unittest
from types import SimpleNamespace as NS
from router.execution_metadata import ExecutionMetadata
from router.tests.test_mt5_trading import FakeAPI


class MetadataTests(unittest.TestCase):
    def setUp(self):
        self.now=100
        self.cfg=dict(server='test',login=10,password='fake')
        self.legs=[dict(account=100,symbol='XAUUSD'),dict(account=200,symbol='XAUUSD')]
        settings=NS(credentials=lambda _:self.cfg.copy(),read=lambda:dict(manual_trade=dict(legs=self.legs)))
        self.worker=ExecutionMetadata(settings,NS(ManagerAPI=FakeAPI),clock=lambda:self.now)
        self.version=('test',10,'fake')

    def tearDown(self):self.worker._disconnect()

    def test_scoped_fresh_copies(self):
        self.worker._sample()
        row=self.worker.get(100,'XAUUSD',self.version)
        self.assertEqual(row[1].Login,100)
        row[1].Rights=0;row[2].VolumeMaxExt=0
        self.assertEqual(self.worker.get(100,'XAUUSD',self.version)[1].Rights,1)
        self.assertGreater(self.worker.get(100,'XAUUSD',self.version)[2].VolumeMaxExt,0)
        self.assertIsNone(self.worker.get(300,'XAUUSD',self.version))
        self.assertIsNone(self.worker.get(100,'OTHER',self.version))
        self.assertIsNone(self.worker.get(100,'XAUUSD',('other',10,'fake')))
        self.now=105
        self.assertIsNone(self.worker.get(100,'XAUUSD',self.version))
        self.now=99
        self.assertIsNone(self.worker.get(100,'XAUUSD',self.version))
        self.assertEqual(self.worker.api.sent,[])

    def test_refresh_updates_permissions_and_configuration_removal_clears_cache(self):
        self.worker._sample();self.worker.api.rights=0
        self.worker._sample()
        self.assertEqual(self.worker.get(100,'XAUUSD',self.version)[1].Rights,0)
        self.legs=[];self.worker._sample()
        self.assertIsNone(self.worker.get(100,'XAUUSD',self.version))
        self.assertIsNone(self.worker.api)

    def test_connection_change_invalidates_previous_snapshot(self):
        self.worker._sample();self.cfg['server']='new'
        self.worker._sample()
        self.assertIsNone(self.worker.get(100,'XAUUSD',self.version))
        self.assertIsNotNone(self.worker.get(100,'XAUUSD',('new',10,'fake')))
