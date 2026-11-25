"""Isolated synthetic UI check. No real credentials, prices, symbol writes or orders."""
import json,os,socket,subprocess,sys,tempfile,time
from pathlib import Path
from urllib.request import urlopen
from playwright.sync_api import sync_playwright,expect
ROOT=Path(__file__).resolve().parents[2]


def run():
    with tempfile.TemporaryDirectory(prefix='synthetic-ui-') as tmp:
        with socket.socket() as listener:listener.bind(('127.0.0.1',0));port=listener.getsockname()[1]
        env=dict(os.environ,ROUTER_DATABASE_URL='sqlite:///'+str(Path(tmp)/'test.db'),ROUTER_CONNECTIONS_PATH=str(Path(tmp)/'empty.json'),ROUTER_LOCAL_AUTO_CONNECT='1',ROUTER_OPERATOR_TOKEN='isolated-synthetic-ui',ROUTER_VIEWER_TOKEN='isolated-viewer')
        log=open(Path(tmp)/'server.log','w',encoding='utf8')
        proc=subprocess.Popen([sys.executable,'-m','uvicorn','router.tests.ui_fixture_app:app','--host','127.0.0.1','--port',str(port),'--no-access-log'],cwd=ROOT,env=env,stdout=log,stderr=log,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        url=f'http://127.0.0.1:{port}'
        try:
            for _ in range(100):
                if proc.poll() is not None:raise RuntimeError('Test backend exited')
                try:
                    if urlopen(url+'/health',timeout=1).status==200:break
                except Exception:time.sleep(.1)
            else:raise RuntimeError('Test startup timeout')
            with sync_playwright() as playwright:
                browser=playwright.chromium.launch(channel='chrome',headless=True)
                page=browser.new_page(viewport=dict(width=1440,height=1000));errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                page.goto(url,wait_until='networkidle')
                expect(page.get_by_role('heading',name='Symbols',exact=True)).to_be_visible()
                nav=page.get_by_role('navigation',name='Main navigation')
                assert nav.get_by_role('button').all_text_contents()==['Symbols','Connections','Safety','Logs']
                row=page.get_by_role('row').filter(has=page.get_by_text('XAUFUT',exact=True))
                row.get_by_role('button',name='Edit',exact=True).click()
                page.get_by_label('BID LP',exact=True).fill('BID_LP')
                page.get_by_role('option',name='BID_LP',exact=True).click()
                page.get_by_label('BID symbol',exact=True).fill('BID_CONTRACT')
                page.get_by_role('option',name='BID_CONTRACT',exact=True).click()
                page.get_by_label('ASK LP',exact=True).fill('ASK_LP')
                page.get_by_role('option',name='ASK_LP',exact=True).click()
                page.get_by_label('ASK symbol',exact=True).fill('ASK_CONTRACT')
                page.get_by_role('option',name='ASK_CONTRACT',exact=True).click()
                page.get_by_label('ASK price field',exact=True).select_option('bid')
                page.get_by_role('switch',name='Live feed',exact=True).click()
                page.get_by_role('button',name='Save',exact=True).click()
                expect(row).to_contain_text('BID_LP')
                expect(row).to_contain_text('ASK_LP')
                expect(row.get_by_role('switch',name='Live feed XAUFUT',exact=True)).to_have_attribute('aria-checked','false')
                state=page.request.get(url+'/api/state').json()
                assert 'positions' not in state and 'requests' not in state and 'rules' not in state
                definition=state['synthetics']['symbols'][0]['definition']
                assert definition['ask']['field']=='bid' and not definition['publish_to_mt5']
                assert state['trading']['effective_mode']=='read'
                page.reload(wait_until='networkidle')
                row=page.get_by_role('row').filter(has=page.get_by_text('XAUFUT',exact=True))
                expect(row).to_contain_text('ASK_LP')
                row.get_by_role('switch',name='Live feed XAUFUT',exact=True).click()
                expect(row.get_by_role('switch',name='Live feed XAUFUT',exact=True)).to_have_attribute('aria-checked','true')
                page.get_by_role('button',name='Add symbol',exact=True).click()
                page.get_by_role('combobox',name='MT5 symbol',exact=True).fill('BASIS2')
                assert page.get_by_text('Use exact value: BASIS2',exact=True).count()==0
                page.get_by_role('option',name='BASIS2',exact=True).click()
                page.get_by_label('BID LP',exact=True).fill('BID_LP')
                page.get_by_role('option',name='BID_LP',exact=True).click()
                page.get_by_label('BID symbol',exact=True).fill('BID_CONTRACT')
                page.get_by_role('option',name='BID_CONTRACT',exact=True).click()
                page.get_by_label('ASK LP',exact=True).fill('ASK_LP')
                page.get_by_role('option',name='ASK_LP',exact=True).click()
                page.get_by_label('ASK symbol',exact=True).fill('ASK_CONTRACT')
                page.get_by_role('option',name='ASK_CONTRACT',exact=True).click()
                page.get_by_role('button',name='Save',exact=True).click()
                second=page.get_by_role('row').filter(has=page.get_by_text('BASIS2',exact=True))
                expect(second).to_be_visible()
                saved=page.request.get(url+'/api/state').json()
                configured=next(r['definition'] for r in saved['synthetics']['symbols'] if r['name']=='BASIS2')
                assert configured['subscribed'] and configured['publish_to_mt5']
                page.request.post(url+'/__test__/price',data=dict(provider='BID_LP',symbol='BID_CONTRACT',bid='2999',ask='3000'))
                delivery=page.request.post(url+'/__test__/price',data=dict(provider='ASK_LP',symbol='ASK_CONTRACT',bid='3000',ask='3001')).json()
                assert any(t['symbol']=='BASIS2' and t['bid']==2999 and t['ask']==3001 for t in delivery['ticks'])
                expect(second).to_contain_text('2,999')
                expect(second).to_contain_text('3,001')
                second.get_by_role('button',name='Remove',exact=True).click()
                expect(second).to_have_count(0)
                page.set_viewport_size(dict(width=390,height=844))
                assert page.evaluate('document.documentElement.scrollWidth<=window.innerWidth')
                assert not errors,errors
                browser.close()
            print('PASS: minimal navigation, MT5 symbol selection, independent mapping, single live-feed switch, automatic feed after Save through fake native writer, persistent configuration, add/remove, no client-position payload and mobile layout')
        finally:
            proc.terminate()
            try:proc.wait(timeout=10)
            except subprocess.TimeoutExpired:proc.kill();proc.wait(timeout=5)
            log.close()

if __name__=='__main__':run()
