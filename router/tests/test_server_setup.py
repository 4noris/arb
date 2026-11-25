import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from router import service
from scripts import server


class ServerSetupTests(unittest.TestCase):
    def test_persistent_transport_and_explicit_environment_override(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'config').mkdir()
            (root/'config'/'router-runtime.json').write_text('{"tick_transport":"native"}')
            with patch.object(service,'ROOT',root),patch.dict('os.environ',{},clear=True):
                self.assertEqual(service.runtime_environment()['ROUTER_TICK_TRANSPORT'],'native')
                with patch.dict('os.environ',{'ROUTER_TICK_TRANSPORT':'manager'}):
                    self.assertEqual(service.runtime_environment()['ROUTER_TICK_TRANSPORT'],'manager')

    def test_configuration_preserves_token_and_other_runtime_settings(self):
        with tempfile.TemporaryDirectory() as directory,patch.object(server,'ROOT',Path(directory)):
            server.configure()
            token=(server.ROOT/'data'/'native-feeder.token').read_text()
            self.assertGreaterEqual(len(token),32)
            path=server.ROOT/'config'/'router-runtime.json'
            path.write_text(json.dumps({'tick_transport':'manager','fixture':True}))
            server.configure()
            self.assertEqual((server.ROOT/'data'/'native-feeder.token').read_text(),token)
            self.assertEqual(json.loads(path.read_text()),{'tick_transport':'native','fixture':True})

    def test_shared_sdk_conflict_does_not_replace_existing_executable(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            source=root/'native'/'bin';source.mkdir(parents=True)
            target=root/'Datafeed';target.mkdir()
            for name in ('FxCubicTOBFeeder.exe','MetaQuotes.MT5CommonAPI64.dll',
                         'MetaQuotes.MT5GatewayAPI64.dll','MT5APIGateway64.dll'):
                (source/name).write_bytes(b'new fixture')
            (target/'FxCubicTOBFeeder.exe').write_bytes(b'existing fixture')
            (target/'MetaQuotes.MT5CommonAPI64.dll').write_bytes(b'existing SDK')
            with patch.object(server,'ROOT',root):
                with self.assertRaisesRegex(ValueError,'Shared SDK DLL differs'):server.install_feeder(target)
            self.assertEqual((target/'FxCubicTOBFeeder.exe').read_bytes(),b'existing fixture')
            self.assertFalse((target/'native-feeder.token').exists())

    def test_invalid_transport_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/'config').mkdir()
            (root/'config'/'router-runtime.json').write_text('{"tick_transport":"typo"}')
            with patch.object(service,'ROOT',root),patch.dict('os.environ',{},clear=True):
                with self.assertRaises(ValueError):service.runtime_environment()
