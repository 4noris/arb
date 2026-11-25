import threading
import unittest
from unittest.mock import Mock
from router.hub_catalog import HubCatalog,normalize


class CatalogTests(unittest.TestCase):
    def responses(self):
        return dict(providers=dict(ok=True,config=[dict(key=dict(id='LP1'),settings=dict(symbols=[dict(key=dict(id='SPOT'))])),dict(key=dict(id='LP2'),settings={})]),symbols=dict(ok=True,config=dict(symbols=[dict(key=dict(id='XAUFUT'),settings=dict(sources=[dict(key=dict(provider='LP1',id='XAUUSD'),settings={}),dict(key=dict(provider='LP2',id='GCZ6'),settings={})]))])))

    def test_provider_symbols_are_scoped_and_deduplicated(self):
        directory=normalize(self.responses())
        self.assertEqual(directory,{'LP1':{'SPOT','XAUUSD'},'LP2':{'GCZ6'}})

    def test_reply_matching_cache_and_provider_filter(self):
        bridge=Mock();bridge.state.return_value=dict(status='connected');bridge.proc=object()
        catalog=HubCatalog(bridge)
        def send(message):
            for scope,data in self.responses().items():catalog.receive(dict(type='catalog',request_id=message['request_id'],scope=scope,**data))
        bridge._send.side_effect=send
        result=catalog.options('symbols','LP2')
        self.assertEqual([item['value'] for item in result['items']],['GCZ6'])
        self.assertEqual(len(catalog.options('providers')['items']),2)
        bridge._send.assert_called_once()
        self.assertEqual(catalog.options('symbols','LP1','xau')['items'][0]['value'],'XAUUSD')

    def test_disconnect_never_serves_old_directory_as_live(self):
        bridge=Mock();bridge.state.return_value=dict(status='paused')
        catalog=HubCatalog(bridge);catalog.cache={'OLD':{'OLD'}};catalog.updated=0
        with self.assertRaises(ValueError):catalog.options('providers')
        bridge._send.assert_not_called()

    def test_denied_config_and_unmatched_replies(self):
        bridge=Mock();bridge.state.return_value=dict(status='connected');bridge.proc=object();catalog=HubCatalog(bridge)
        def send(message):
            catalog.receive(dict(request_id='unmatched',scope='providers',ok=True,config=[]))
            for scope in ('providers','symbols'):catalog.receive(dict(request_id=message['request_id'],scope=scope,ok=False,config=None))
        bridge._send.side_effect=send
        with self.assertRaises(ValueError):catalog.directory()
        self.assertEqual(catalog.pending,{})

if __name__=='__main__':unittest.main()
