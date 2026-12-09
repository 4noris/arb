from datetime import datetime,timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock,patch
from pydantic import ValidationError
from router.connections import ConnectionSettings
from router.synthetic import SyntheticBook,SyntheticDefinition,PriceSource,SyntheticInput,load_registry,save_registry
from router.mt5_bridge import MT5Bridge
from router.bridge_live import BridgeLive
from router.engine import Engine


class SyntheticTests(unittest.TestCase):
    def setUp(self):
        self.now=1795130000.0
        self.definition=SyntheticDefinition(name='XAUFUT',bid=PriceSource(provider='FUT',symbol='GC'),ask=PriceSource(provider='SPOT',symbol='GOLD',field='ask'),subscribed=True,publish_to_mt5=True).model_dump(mode='json')
        self.registry=dict(revision=0,definitions=[self.definition])
        self.book=SyntheticBook(self.registry,clock=lambda:self.now,monotonic=lambda:self.now)

    def tick(self,provider,symbol,bid,ask,stamp=None):
        return self.book.ingest(dict(type='price',feed='providerPrices',provider=provider,symbol=symbol,bid=bid,ask=ask,source_time=stamp or datetime.fromtimestamp(self.now,timezone.utc).isoformat()))

    def populate(self):
        self.tick('FUT','GC',2999,3000);self.tick('SPOT','GOLD',3000,3001)

    def test_independent_fields_and_multiple_symbols(self):
        second={**self.definition,'name':'OTHER','bid':dict(provider='SPOT',symbol='GOLD',field='bid'),'ask':dict(provider='FUT',symbol='GC',field='ask')}
        self.book.configure(dict(revision=1,definitions=[self.definition,second]));self.populate()
        rows=self.book.snapshot(True)['symbols']
        self.assertEqual(rows[0]['expected'],dict(bid='2999',ask='3001'))
        self.assertEqual(rows[1]['expected'],dict(bid='3000',ask='3000'))
        self.assertTrue(rows[1]['crossed'])
        self.assertFalse(rows[1]['can_publish'])

    def test_provider_named_hub_never_collides_with_base_price_cache(self):
        definition={**self.definition,'bid':dict(provider='HUB',symbol='XAUFUT',field='bid')}
        self.book.configure(dict(revision=1,definitions=[definition]))
        self.book.ingest(dict(type='price',feed='basePrices',provider='HUB',symbol='XAUFUT',bid='100',ask='200',source_time='unknown'))
        self.assertIsNone(self.book.snapshot(True)['symbols'][0]['expected']['bid'])
        self.tick('HUB','XAUFUT',111,112)
        row=self.book.snapshot(True)['symbols'][0]
        self.assertEqual(row['expected']['bid'],'111');self.assertEqual(row['quotes']['hub']['bid'],'100')

    def test_blank_and_unsubscribed_never_manufacture_prices(self):
        self.book.configure(dict(revision=1,definitions=[{**self.definition,'subscribed':False,'publish_to_mt5':False}]))
        self.populate();row=self.book.snapshot(True)['symbols'][0]
        self.assertEqual(row['expected'],dict(bid=None,ask=None));self.assertEqual(row['reason'],'Not subscribed')

    def test_memory_bounded_and_latest_value_only(self):
        for i in range(10000):
            self.tick('UNMAPPED','IGNORE',1,2)
            self.tick('FUT','GC',2999+i/100000,3000+i/100000)
        self.assertEqual(len(self.book.quotes),1)
        self.assertEqual(len(self.book.needed),2)

    def test_old_source_time_duplicate_disconnect_and_unverified_time_block_output(self):
        self.populate();self.assertTrue(self.book.snapshot(True)['symbols'][0]['can_publish'])
        self.assertFalse(self.book.snapshot(False)['symbols'][0]['can_publish'])
        self.now+=3;self.assertFalse(self.book.snapshot(True)['symbols'][0]['can_publish'])
        self.tick('FUT','GC',2999,3000,'unknown');self.tick('SPOT','GOLD',3000,3001,'unknown')
        row=self.book.snapshot(True)['symbols'][0];self.assertTrue(row['receiving']);self.assertFalse(row['can_publish'])
        self.assertFalse(self.tick('SPOT','GOLD',3000,3001,'unknown'))

    def test_expired_prices_clear_and_recover_without_changing_guard(self):
        self.populate()
        self.now+=2.1
        row=self.book.snapshot(True)['symbols'][0]
        self.assertEqual(row['expected'],dict(bid=None,ask=None))
        self.assertIsNone(row['spread'])
        self.assertFalse(row['can_publish'])
        self.assertTrue(row['quotes']['bid']['stale'])
        self.populate()
        self.assertTrue(self.book.snapshot(True)['symbols'][0]['can_publish'])

    def test_registry_validation_and_optimistic_persistence(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'config.json')
            item=SyntheticInput(**self.registry);save_registry(settings,item)
            self.assertEqual(load_registry(settings)['revision'],1)
            with self.assertRaises(ValueError):save_registry(settings,item)
            empty=save_registry(settings,SyntheticInput(revision=1,definitions=[]))
            self.assertEqual(empty['definitions'],[])
        with self.assertRaises(ValidationError):SyntheticInput(revision=0,definitions=[self.definition,{**self.definition,'name':'xaufut'}])
        with self.assertRaises(ValidationError):SyntheticDefinition(name='BAD',subscribed=True)

    def test_legacy_mapping_migration_preserves_source_roles(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'config.json');settings.save('market',dict(spot_provider='ONE',spot_symbol='GOLD',future_provider='TWO',future_symbol='GC'))
            definition=load_registry(settings)['definitions'][0]
            self.assertEqual(definition['bid']['provider'],'TWO');self.assertEqual(definition['ask']['provider'],'ONE')
            self.assertTrue(definition['subscribed']);self.assertFalse(definition['publish_to_mt5'])

    def worker(self):
        worker=MT5Bridge(Mock(),self.book)
        worker.update(status="connected",last_update=__import__("time").time())
        worker.set_server_clock(int(self.now*1000),self.now,self.now)
        return worker

    def test_real_adapter_shape_output_is_opt_in_guarded_and_deduplicated(self):
        self.populate();worker=self.worker();api=Mock();api.SymbolRequest.return_value=SimpleNamespace(Digits=2);api.TickAdd.return_value=True
        module=SimpleNamespace(MTTick=lambda:SimpleNamespace())
        worker.publish_latest(api,module,True);worker.publish_latest(api,module,True)
        api.TickAdd.assert_called_once();tick=api.TickAdd.call_args.args[0]
        self.assertEqual(tick.symbol,'XAUFUT');self.assertEqual((tick.bid,tick.ask),(2999,3001))
        self.assertEqual(worker.publisher_state()['XAUFUT']['status'],'accepted by MT5')
        self.assertFalse(worker.publisher_state()['XAUFUT']['client_delivery_verified'])
        api.PositionRequestByGroup.assert_not_called();api.UserRequestByGroup.assert_not_called()

    def test_missing_symbol_or_rejected_tick_latches_output_not_retried_blindly(self):
        self.populate();worker=self.worker();api=Mock();api.SymbolRequest.return_value=None
        module=SimpleNamespace(MTTick=lambda:SimpleNamespace())
        worker.publish_latest(api,module,True);worker.publish_latest(api,module,True)
        api.SymbolRequest.assert_called_once();api.TickAdd.assert_not_called()
        worker=self.worker();api.SymbolRequest.return_value=SimpleNamespace(Digits=2);api.TickAdd.return_value=False
        worker.publish_latest(api,module,True);worker.publish_latest(api,module,True)
        api.TickAdd.assert_called_once()

    def test_subscriptions_updated_without_reconnecting_or_sending_orders(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'config.json');bridge=BridgeLive(settings)
            save_registry(settings,SyntheticInput(**self.registry));bridge._update(status='connected');bridge.last_reply=bridge.clock()
            with patch.object(bridge,'_send') as send,patch.object(bridge,'_close') as close:
                bridge.refresh_subscriptions()
                self.assertEqual(send.call_args.args[0]['type'],'subscriptions');close.assert_not_called()
                self.assertEqual(len(bridge.book.needed),2)

    def test_slow_metadata_cannot_publish_expired_or_unsubscribed_quotes(self):
        self.populate();worker=self.worker();api=Mock();module=SimpleNamespace(MTTick=lambda:SimpleNamespace())
        def slow_metadata(name):
            self.now+=3
            return SimpleNamespace(Digits=2)
        api.SymbolRequest.side_effect=slow_metadata
        worker.publish_latest(api,module,True);api.TickAdd.assert_not_called()

    def test_disabled_outputs_do_not_wake_the_mt5_worker_for_price_ticks(self):
        self.book.configure(dict(revision=1,definitions=[{**self.definition,'publish_to_mt5':False}]))
        worker=self.worker()
        for i in range(10000):worker.offer()
        self.assertFalse(worker.wake.is_set())

    def test_websocket_quote_updates_are_event_driven_compact_deltas(self):
        from fastapi.testclient import TestClient
        import router.api as api
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'config.json');save_registry(settings,SyntheticInput(**self.registry))
            bridge=BridgeLive(settings);bridge._update(status='connected');bridge.last_reply=bridge.clock()
            engine=Engine('sqlite:///'+str(Path(tmp)/'test.db'));mt5=Mock();mt5.state.return_value=dict(status='connected');mt5.publisher_state.return_value={}
            with patch.object(api,'settings',settings),patch.object(api,'engine',engine),patch.object(api,'bridge',bridge),patch.object(api,'mt5',mt5),patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'unit-websocket'}):
                client=TestClient(api.app)
                with client.websocket_connect('/ws') as ws:
                    ws.send_json(dict(token='unit-websocket'))
                    initial=ws.receive_json();self.assertIn('synthetics',initial);self.assertNotIn('positions',initial)
                    bridge.book.ingest(dict(type='price',feed='providerPrices',provider='FUT',symbol='GC',bid='2999',ask='3000',source_time='unknown'))
                    bridge.notify_quotes()
                    packet=ws.receive_json();self.assertEqual(packet['type'],'quotes');self.assertEqual(packet['updates'][0]['name'],'XAUFUT')
                    self.assertNotIn('definition',packet['updates'][0]);self.assertNotIn('settings',packet)
            engine.db.dispose()

    def test_mt5_symbol_validation_requires_an_exact_existing_server_symbol(self):
        import threading
        worker=self.worker();api=Mock();api.SymbolRequest.return_value=SimpleNamespace(Symbol='#GOLD')
        job=dict(kind='validate_symbols',names=['#GOLD'],done=threading.Event(),result=None,error=None)
        worker._directory(api,job);self.assertTrue(job['result']);self.assertTrue(job['done'].is_set())
        job=dict(kind='validate_symbols',names=['MISSING'],done=threading.Event(),result=None,error=None)
        worker._directory(api,job);self.assertIsNotNone(job['error']);api.TickAdd.assert_not_called()
        self.assertEqual(SyntheticDefinition(name='#GOLD').name,'#GOLD')

    def test_api_does_not_save_or_subscribe_an_unverified_mt5_target(self):
        import router.api as api
        from fastapi.testclient import TestClient
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'config.json');mt5=Mock();mt5.validate_symbols.side_effect=ValueError('Select an existing MT5 symbol');bridge=Mock()
            with patch.object(api,'settings',settings),patch.object(api,'mt5',mt5),patch.object(api,'bridge',bridge),patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'unit-target'}):
                response=TestClient(api.app).post('/api/synthetics',json=self.registry,headers={'Authorization':'Bearer unit-target'})
                self.assertEqual(response.status_code,422);self.assertNotIn('synthetics',settings.read());bridge.refresh_subscriptions.assert_not_called()

    def test_measured_hub_clock_skew_keeps_fresh_quotes_fresh_without_widening_age_limit(self):
        def iso(stamp):return datetime.fromtimestamp(stamp,timezone.utc).isoformat()
        self.tick('FUT','GC',2999,3000,iso(self.now+3));self.tick('SPOT','GOLD',3000,3001,iso(self.now+3))
        self.assertFalse(self.book.snapshot(True)['symbols'][0]['can_publish'])
        result=self.book.synchronize_clock(dict(started_at=iso(self.now-.1),received_at=iso(self.now+.1),dates=[dict(path='/result/time',utc=iso(self.now+3))]))
        self.assertTrue(result);self.assertTrue(self.book.snapshot(True)['symbols'][0]['can_publish'])
        self.now+=91;self.tick('FUT','GC',2999,3000,iso(self.now+3));self.tick('SPOT','GOLD',3000,3001,iso(self.now+3))
        self.assertFalse(self.book.snapshot(True)['symbols'][0]['can_publish'])

    def test_clock_calibration_rejects_slow_or_implausible_samples_and_still_blocks_old_quotes(self):
        def iso(stamp):return datetime.fromtimestamp(stamp,timezone.utc).isoformat()
        self.assertFalse(self.book.synchronize_clock(dict(started_at=iso(self.now-3),received_at=iso(self.now),dates=[dict(path='/result/time',utc=iso(self.now))])))
        self.assertFalse(self.book.synchronize_clock(dict(started_at=iso(self.now),received_at=iso(self.now+.1),dates=[dict(path='/result/time',utc=iso(self.now+1000))])))
        self.book.synchronize_clock(dict(started_at=iso(self.now-.1),received_at=iso(self.now+.1),dates=[dict(path='/result/time',utc=iso(self.now+3))]))
        self.tick('FUT','GC',2999,3000,iso(self.now-10));self.tick('SPOT','GOLD',3000,3001,iso(self.now-10))
        self.assertFalse(self.book.snapshot(True)['symbols'][0]['can_publish'])

    def test_exact_source_and_synthetic_spreads(self):
        self.tick('FUT','GC','100.10','100.23');self.tick('SPOT','GOLD','100.40','100.57')
        row=self.book.snapshot(True)['symbols'][0]
        self.assertEqual(row['quotes']['bid']['spread'],'0.13');self.assertEqual(row['quotes']['ask']['spread'],'0.17');self.assertEqual(row['spread'],'0.47')

    def test_native_tick_readback_reports_server_quote(self):
        import threading
        worker=self.worker();api=Mock();api.TickLast.return_value=[SimpleNamespace(bid=100.1,ask=100.3,datetime_msc=100000)]
        job=dict(kind='tick',symbol='XAUFUT',done=threading.Event(),result=None,error=None)
        with patch.dict('sys.modules',{'MT5Manager':SimpleNamespace(LastError=lambda:(0,0,'OK'))}):worker._directory(api,job)
        self.assertTrue(job['result']['available']);self.assertEqual(job['result']['bid'],'100.1');api.TickAdd.assert_not_called()

    def test_native_tick_readback_never_marks_invalid_or_crossed_quotes_available(self):
        import threading
        for bid,ask in ((101,100),(0,100),(-1,100),(float('inf'),float('inf')),(100,float('nan'))):
            worker=self.worker();api=Mock()
            api.TickLast.return_value=[SimpleNamespace(bid=bid,ask=ask,datetime_msc=100000)]
            job=dict(kind='tick',symbol='XAUFUT',done=threading.Event(),result=None,error=None)
            with patch.dict('sys.modules',{'MT5Manager':SimpleNamespace(LastError=lambda:(0,0,'OK'))}):worker._directory(api,job)
            self.assertFalse(job['result']['available']);self.assertTrue(job['done'].is_set())
            api.TickAdd.assert_not_called()

    def test_mt5_output_timestamp_tracks_broker_clock_and_expires(self):
        worker=self.worker();server_ms=int((self.now+7203)*1000)
        self.assertTrue(worker.set_server_clock(server_ms,self.now,self.now))
        self.assertEqual(worker.target_time_ms(),server_ms)
        self.now+=1;self.assertEqual(worker.target_time_ms(),server_ms+1000)
        self.now+=20
        with self.assertRaises(RuntimeError):worker.target_time_ms()
        self.assertFalse(worker.set_server_clock(True,self.now,self.now))
        self.assertFalse(worker.set_server_clock(12345,self.now,self.now))

    def test_api_snapshot_never_reads_position_or_routing_tables(self):
        from sqlalchemy import event
        with tempfile.TemporaryDirectory() as tmp:
            engine=Engine('sqlite:///'+str(Path(tmp)/'test.db'));queries=[]
            event.listen(engine.db,'before_cursor_execute',lambda conn,cursor,statement,params,context,many:queries.append(statement))
            state=engine.bridge_snapshot()
            self.assertNotIn('positions',state);self.assertNotIn('requests',state)
            self.assertFalse(any('mt5_live_positions' in s or 'routing_rules' in s or 'hedge_requests' in s for s in queries))
            engine.db.dispose()

if __name__=='__main__':unittest.main()
