"""Exercise MT5's real discovery command in an isolated deployment folder."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

source=Path(__file__).resolve().parent/'bin'
with tempfile.TemporaryDirectory(prefix='fxc-feeder-discovery-') as folder:
    target=Path(folder)
    for name in ('FxCubicTOBFeeder.exe','MetaQuotes.MT5CommonAPI64.dll',
                 'MetaQuotes.MT5GatewayAPI64.dll','MT5APIGateway64.dll'):
        shutil.copy2(source/name,target/name)
    env=dict(os.environ,FXC_FEEDER_TOKEN_FILE=str(target/'missing.token'))
    result=subprocess.run([str(target/'FxCubicTOBFeeder.exe'),'/description'],
                          cwd=target,env=env,capture_output=True,timeout=10)
    assert result.returncode==0, f'Discovery failed: {result.returncode}'
    raw=(target/'FxCubicTOBFeeder.exe.description').read_bytes()
    description=raw.decode('utf-16') if raw.startswith((b'\xff\xfe',b'\xfe\xff')) else raw.decode('utf-8')
    assert 'FeedName=FxCubic TOB Feeder' in description
    assert 'FeedModuleID=FxCubicTOB' in description
    assert 'FeedModes=1' in description
    assert not (target/'missing.token').exists()
    print('PASS: MT5 /description generates quote module metadata without credentials or backend.')
