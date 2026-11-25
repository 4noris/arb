import json
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch,Mock

from router.connections import ConnectionSettings
from router.engine import Engine
from router.bridge_live import BridgeLive
from router.mt5_live import MT5Live


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.settings=ConnectionSettings(Path(self.tmp.name)/'connections.json')
        self.engine=Engine('sqlite:///'+str(Path(self.tmp.name)/'live.db'))

    def tearDown(self):
        self.engine.db.dispose()
        self.tmp.cleanup()

    def test_absent_lp_data_remains_unavailable(self):
        self.engine.publish_mt5([dict(id='fixture:1',symbol='UNIT',volume='10',account='1')],1000)
        symbol=self.engine.snapshot()['symbols'][0]
        self.assertEqual(symbol['client'],'10')
        self.assertIsNone(symbol['lp'])
        self.assertIsNone(symbol['unhedged'])
        self.assertEqual(self.engine.snapshot()['requests'],[])

    def test_no_automatic_fill_path(self):
        with self.assertRaises(RuntimeError):self.engine.tick()
        self.assertEqual(self.engine.snapshot()['requests'],[])

    def test_blank_bridge_does_not_launch_or_connect(self):
        bridge=BridgeLive(self.settings)
        with patch('router.bridge_live.subprocess.Popen') as launch:
            with self.assertRaises(ValueError):bridge.connect()
            launch.assert_not_called()
        self.assertEqual(bridge.state()['status'],'not_configured')

    def test_passwords_encrypted_and_never_public(self):
        secret='unit-fixture-only'
        self.settings.save('bridge',dict(server='',port=None,username='unit'),secret)
        stored=self.settings.path.read_text()
        self.assertNotIn(secret,stored)
        self.assertNotIn('protected_password',json.dumps(self.settings.public()))
        self.assertTrue(self.settings.public()['bridge']['password_saved'])
        self.assertEqual(self.settings.credentials('bridge')['password'],secret)
        self.settings.save('bridge',dict(server='localhost',port=1234,username='unit'))
        self.assertEqual(self.settings.credentials('bridge')['password'],secret)

    def test_stale_feed_cannot_remain_connected(self):
        feed=MT5Live(self.settings,self.engine.publish_mt5)
        feed.update(status='connected',last_update=1)
        self.assertEqual(feed.state()['status'],'stale')

    def test_opposite_live_positions_net_but_not_across_symbols(self):
        self.engine.publish_mt5([dict(id='1',symbol='ONE',volume='10'),dict(id='2',symbol='ONE',volume='-4'),dict(id='3',symbol='TWO',volume='3')],1000)
        rows={s['symbol']:s for s in self.engine.snapshot()['symbols']}
        self.assertEqual(rows['ONE']['client'],'6')
        self.assertEqual(rows['TWO']['client'],'3')

    def test_rules_select_only_matching_group_or_account(self):
        self.engine.set_rule('UNIT',dict(a_percent='10'))
        self.engine.set_rule('UNIT',dict(a_percent='40'),group='real\\target')
        self.engine.set_rule('UNIT',dict(a_percent='80'),account='12345')
        with self.engine.db.connect() as c:
            self.assertEqual(self.engine.rule(c,'UNIT','111','real\\target')['a_percent'],'40')
            self.assertEqual(self.engine.rule(c,'UNIT','12345','real\\target')['a_percent'],'80')
            self.assertEqual(self.engine.rule(c,'UNIT','111','real\\other')['a_percent'],'10')
            self.assertEqual(self.engine.rule(c,'UNIT','12345','real\\other')['a_percent'],'80')

    def test_group_rule_does_not_match_unrelated_accounts(self):
        self.engine.set_rule('UNIT',{},group='real\\target')
        with self.engine.db.connect() as c:
            with self.assertRaises(ValueError):self.engine.rule(c,'UNIT','111','real\\other')

    def test_invalid_scopes_refused_before_saving(self):
        for account,group in [('', '*'),('abc','*'),('0','*'),('*',''),('*','real*')]:
            with self.assertRaises(ValueError):self.engine.set_rule('UNIT',{},account=account,group=group)

    def test_directory_search_uses_full_accounts_and_symbol_descriptions(self):
        feed=MT5Live(self.settings,self.engine.publish_mt5)
        api=SimpleNamespace(UserRequestByGroup=lambda mask:[SimpleNamespace(Login=12345,Name='Client One',Group='real\\target')],
            SymbolRequestArray=lambda mask,group:[SimpleNamespace(Symbol='UNIT',Description='Unit instrument')])
        with patch('router.mt5_live.request_groups',return_value=(['real\\target'],None)):
            feed.refresh_directory(api)
        self.assertEqual(feed.options('accounts','client one')['items'][0]['value'],'12345')
        self.assertEqual(feed.options('groups','TARGET')['items'][0]['value'],'real\\target')
        self.assertEqual(feed.options('symbols','instrument')['items'][0]['value'],'UNIT')
        self.assertEqual(feed.options('accounts','no-match')['matched'],0)

    def test_directory_queries_are_bounded(self):
        feed=MT5Live(self.settings,self.engine.publish_mt5)
        feed.directory['accounts']=[dict(value=str(i),label=str(i),detail='group') for i in range(100)]
        result=feed.options('accounts','',10)
        self.assertEqual(len(result['items']),10)
        self.assertEqual(result['matched'],100)
        self.assertTrue(result['has_more'])

    def test_edit_moves_existing_rule_to_new_target(self):
        original=self.engine.set_rule('OLD',dict(a_percent='40'),group='real\\one')
        changed=self.engine.set_rule('NEW',dict(a_percent='55'),account='12345',original_id=original)
        rows=self.engine.snapshot()['rules']
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['id'],changed)
        self.assertEqual(rows[0]['symbol'],'NEW')
        self.assertEqual(rows[0]['account'],'12345')
        self.engine.set_rule('NEW',dict(a_percent='60'),account='12345',original_id=changed)
        self.assertEqual(len(self.engine.snapshot()['rules']),1)

    def test_edit_collision_preserves_both_rules(self):
        original=self.engine.set_rule('UNIT',dict(a_percent='40'),group='real\\one')
        self.engine.set_rule('UNIT',dict(a_percent='70'),account='12345')
        with self.assertRaisesRegex(ValueError,'already exists'):
            self.engine.set_rule('UNIT',dict(a_percent='55'),account='12345',original_id=original)
        rows=self.engine.snapshot()['rules']
        self.assertEqual(len(rows),2)
        self.assertTrue(any(row['id']==original for row in rows))
        with self.engine.db.connect() as c:
            self.assertEqual(self.engine.rule(c,'UNIT','12345','real\\one')['a_percent'],'70')

    def test_edit_missing_rule_does_not_create_another(self):
        with self.assertRaisesRegex(ValueError,'no longer exists'):
            self.engine.set_rule('UNIT',{},original_id='missing')
        self.assertEqual(self.engine.snapshot()['rules'],[])

    def configure_bridge_fixture(self):
        self.settings.save('bridge',dict(server='127.0.0.1',port=9999,username='unit',auto_connect=True),'unit-fixture')

    def test_bridge_connects_from_saved_settings_and_backs_off_failures(self):
        self.configure_bridge_fixture()
        now=[1000.]
        bridge=BridgeLive(self.settings,clock=lambda:now[0])
        with patch.object(bridge,'_open',side_effect=OSError('fixture failure')) as opening:
            bridge.maintain()
            self.assertEqual(opening.call_count,1)
            self.assertEqual(bridge.state()['next_retry_at'],1001.)
            bridge.maintain()
            self.assertEqual(opening.call_count,1)
            now[0]=1001.
            bridge.maintain()
            self.assertEqual(opening.call_count,2)
            self.assertEqual(bridge.state()['next_retry_at'],1003.)
            for _ in range(10):now[0]+=60;bridge.maintain()
            self.assertEqual(bridge.retry_delay,60)

    def test_bridge_crash_retries_without_operator_action(self):
        self.configure_bridge_fixture()
        bridge=BridgeLive(self.settings,clock=lambda:1000.)
        proc=Mock();proc.poll.return_value=1
        bridge.proc=proc
        bridge._update(status='connected')
        bridge.last_reply=1000.
        bridge.maintain()
        self.assertIsNone(bridge.proc)
        self.assertEqual(bridge.state()['status'],'disconnected')
        self.assertEqual(bridge.state()['next_retry_at'],1001.)

    def test_operator_pause_survives_restart_and_shutdown_does_not_pause(self):
        self.configure_bridge_fixture()
        bridge=BridgeLive(self.settings)
        bridge.stop()
        self.assertTrue(self.settings.credentials('bridge')['auto_connect'])
        bridge.disconnect()
        self.assertFalse(self.settings.credentials('bridge')['auto_connect'])
        restarted=BridgeLive(self.settings)
        with patch.object(restarted,'_open') as opening:
            restarted.maintain()
            opening.assert_not_called()
        self.assertEqual(restarted.state()['status'],'paused')

    def test_bridge_stale_health_never_displays_connected(self):
        bridge=BridgeLive(self.settings,clock=lambda:1000.)
        bridge._update(status='connected')
        bridge.last_reply=980.
        self.assertEqual(bridge.state()['status'],'stale')


if __name__=='__main__':unittest.main()


class BridgeEndpointTests(unittest.TestCase):
    def test_combined_endpoint(self):
        from router.connections import parse_bridge_endpoint
        self.assertEqual(parse_bridge_endpoint('127.0.0.1:8085'),('127.0.0.1',8085))
        self.assertEqual(parse_bridge_endpoint('api.example:1234'),('api.example',1234))
        for value in ('https://api.example:8085','user@api.example:8085','api.example','host:0','host:65536','host:abc'):
            with self.assertRaises(ValueError):parse_bridge_endpoint(value)

    def test_endpoint_save_preserves_saved_password(self):
        from fastapi.testclient import TestClient
        import router.api as api
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'settings.json')
            settings.save('bridge',dict(server='old.example',port=8085,username='unit'),'unit-fixture-secret')
            encrypted=settings.read()['bridge']['protected_password']
            bridge=Mock()
            with patch.object(api,'settings',settings),patch.object(api,'bridge',bridge),patch.object(api,'audit_change'),patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'unit-endpoint'}):
                response=TestClient(api.app).post('/api/connections/bridge',json=dict(endpoint='new.example:1234',username='unit',password=''),headers={'Authorization':'Bearer unit-endpoint'})
                self.assertEqual(response.status_code,200)
                saved=settings.read()['bridge'];self.assertEqual((saved['server'],saved['port']),('new.example',1234));self.assertEqual(saved['protected_password'],encrypted)
                bridge.settings_changed.assert_called_once()
