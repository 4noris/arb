"""Concurrent UI/API acceptance with isolated fake broker adapters only."""
import json,os,socket,subprocess,sys,tempfile,time,re
from pathlib import Path
from urllib.request import urlopen
from playwright.sync_api import sync_playwright,expect
from router.tests.synthetic_ui_acceptance import TestDirectory
ROOT=Path(__file__).resolve().parents[2]

def run():
    with TestDirectory(prefix='concurrent-ui-') as tmp:
        with socket.socket() as listener:listener.bind(('127.0.0.1',0));port=listener.getsockname()[1]
        env=dict(os.environ,ROUTER_DATABASE_URL='sqlite:///'+str(Path(tmp)/'engine.db'),ROUTER_ARBITRAGE_DATABASE=str(Path(tmp)/'arb.db'),ROUTER_MANUAL_LIVE_DATABASE=str(Path(tmp)/'manual.db'),ROUTER_CONNECTIONS_PATH=str(Path(tmp)/'settings.json'),ROUTER_LOCAL_AUTO_CONNECT='1',ROUTER_OPERATOR_TOKEN='isolated-concurrency',ROUTER_VIEWER_TOKEN='isolated-viewer')
        with open(Path(tmp)/'server.log','w',encoding='utf-8') as log:
            proc=subprocess.Popen([sys.executable,'-m','uvicorn','router.tests.ui_fixture_app:app','--host','127.0.0.1','--port',str(port),'--no-access-log'],cwd=ROOT,env=env,stdout=log,stderr=log,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            url=f'http://127.0.0.1:{port}'
            try:
                for _ in range(100):
                    try:
                        if urlopen(url+'/health',timeout=1).status==200:break
                    except Exception:time.sleep(.1)
                with sync_playwright() as p:
                    browser=p.chromium.launch(channel='chrome',headless=True);page=browser.new_page(viewport={'width':1500,'height':1000});errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                    page.add_init_script("localStorage.setItem('running-trade-numbers-v1',JSON.stringify({'concurrent_trade_005':5,'concurrent_trade_007':7,'concurrent_trade_008':8,'concurrent_trade_009':9}));")
                    page.request.post(url+'/login',form={'username':'admin','password':'admin'})
                    page.goto(url,wait_until='networkidle')
                    legs=[dict(connection='mt5-1',account='100',symbol='XAUUSD',side='buy',lots='0.01',deviation_points=20),dict(connection='mt5-2',account='101',symbol='GOLD',side='sell',lots='0.01',deviation_points=20)]
                    response=page.request.post(url+'/api/manual-trade',data={'revision':0,'legs':legs,'execution_mode':'normal'});assert response.ok,response.text()
                    response=page.request.post(url+'/api/operator/mode',data={'revision':1,'mode':'trade'});assert response.ok,response.text()
                    assert page.request.post(url+'/__test__/seed-concurrent-trades').ok
                    page.reload(wait_until='networkidle')
                    running=page.get_by_role('region',name='Running positions',exact=True);comparison=page.get_by_role('region',name='Live price comparison',exact=True)
                    def close(number):return running.get_by_role('button',name=f'Close pair concurrent_trade_{number:03d}',exact=True)
                    expect(close(5)).to_be_enabled(timeout=10000)
                    prices=page.get_by_role('heading',name='Prices & PnL',exact=True)
                    assert prices.evaluate("node=>Boolean(node.compareDocumentPosition(document.querySelector('.trade-configuration')) & Node.DOCUMENT_POSITION_FOLLOWING)"),'Live dashboard must precede trade setup'
                    setup=page.locator('details.trade-configuration')
                    setup.locator('summary').click()
                    assert setup.get_attribute('open') is None
                    page.evaluate('window.scrollTo(0,0)')
                    reports=ROOT/'data/test-reports';reports.mkdir(parents=True,exist_ok=True)
                    if page.locator('html').get_attribute('data-theme')!='dark':page.get_by_role('button',name='Switch to dark theme').click()
                    page.screenshot(path=str(reports/'minimal-dashboard-dark.png'))
                    page.get_by_role('button',name='Switch to light theme').click()
                    page.screenshot(path=str(reports/'minimal-dashboard-light.png'))
                    page.set_viewport_size({'width':390,'height':844})
                    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth'),'Mobile layout overflow'
                    page.screenshot(path=str(reports/'minimal-dashboard-mobile.png'))
                    page.set_viewport_size({'width':1500,'height':1000})
                    page.get_by_role('button',name='Switch to dark theme').click()
                    setup.locator('summary').click()
                    running.get_by_role('checkbox',name='Select trade 5',exact=True).check()
                    dropped=[]
                    def gateway_failure_after_accept(route):
                        request=route.request
                        payload=request.post_data_json if request.method=='POST' else None
                        if payload and payload.get('kind')=='pair' and any(leg.get('position_id')=='51' for leg in payload.get('payload',{}).get('legs',[])):
                            accepted=route.fetch();assert accepted.ok
                            dropped.append(payload['payload']['request_id'])
                            route.fulfill(status=503,content_type='application/json',body='{"detail":"Injected gateway failure after durable acceptance"}')
                            page.unroute('**/api/manual-trade/requests',gateway_failure_after_accept)
                        else:route.continue_()
                    page.route('**/api/manual-trade/requests',gateway_failure_after_accept)
                    with page.expect_response(lambda response:response.url.endswith('/api/manual-trade/requests') and response.status==503):
                        close(5).click()
                    assert len(dropped)==1

                    expect(close(5)).to_be_disabled()
                    expect(close(5)).to_have_text(re.compile('Closing|Pending'))
                    action_text=close(5).locator('xpath=parent::td').inner_text()
                    assert action_text.count('Closing')+action_text.count('Pending')==1,action_text
                    expect(running.get_by_role('checkbox',name='Select trade 5',exact=True)).to_be_enabled()
                    expect(close(7)).to_be_enabled();expect(close(8)).to_be_enabled()
                    expect(comparison.get_by_role('button',name='Close all',exact=True)).to_be_enabled()
                    expect(comparison.get_by_role('button',name='Place both trades',exact=True)).to_be_enabled()
                    running.get_by_role('checkbox',name='Select trade 9',exact=True).check()
                    expect(comparison.get_by_role('button',name='Close both',exact=True)).to_be_enabled()
                    close(7).click();close(8).click()
                    expect(close(7)).to_be_disabled();expect(close(8)).to_be_disabled();expect(close(9)).to_be_enabled()
                    duplicate=page.request.post(url+'/api/manual-trade/requests',data={'kind':'pair','payload':{'request_id':'duplicate_close_ui_005','legs':[{**leg,'position_id':str(51+index),'side':'sell' if index==0 else 'buy'} for index,leg in enumerate(legs)]}})
                    assert duplicate.status==409,duplicate.text()
                    assert len(page.request.get(url+'/__test__/concurrent-state').json()['remaining'])==8
                    comparison.get_by_role('button',name='Place both trades',exact=True).click()
                    expect(page.get_by_label('Execution notifications')).to_contain_text('Trades placed',timeout=10000)
                    expect(page.locator('details.execution-log')).not_to_have_attribute('open','')
                    page.request.post(url+'/__test__/shift-pnl')
                    expect(running).to_contain_text('4.00',timeout=5000)
                    page.request.post(url+'/__test__/account-price',data={'quotes':[{'symbol':'XAUUSD','bid':'2100.00','ask':'2100.20'},{'symbol':'GOLD','bid':'2101.00','ask':'2101.20'}]})
                    expect(comparison.locator('.comparison-symbols')).to_contain_text('2100.10',timeout=5000)
                    comparison.get_by_role('button',name='Close all',exact=True).click()
                    expect(close(9)).to_be_disabled()
                    assert page.request.post(url+'/__test__/release-closes').ok
                    expect(running).to_contain_text('Partially Closed',timeout=10000)
                    expect(running.get_by_role('button',name='Close remaining',exact=True)).to_be_enabled()
                    expect(running).to_contain_text('101-72')
                    expect(running).not_to_contain_text('100-71')
                    for number in (5,8,9):expect(running.get_by_role('checkbox',name=f'Select trade {number}',exact=True)).to_have_count(0)
                    state=page.request.get(url+'/__test__/concurrent-state').json()
                    assert len(state['sends'])==8 and len({row['ticket'] for row in state['sends']})==8,state
                    assert state['remaining']==['72'],state
                    expect(comparison.get_by_role('button',name='Place both trades',exact=True)).to_be_enabled()
                    expect(page.get_by_label('Execution notifications')).to_have_count(0,timeout=7000)
                    expect(page.get_by_label('Execution warnings')).to_contain_text('partially closed')
                    page.locator('details.execution-log > summary').click()
                    expect(page.locator('.execution-log-rows')).to_contain_text('closed')
                    expect(page.get_by_text('Open positions, including swap.',exact=True)).to_have_count(0)
                    # A partial trade must remain selectable. Closing its second
                    # account leg must never map it to the first account slot.
                    running.get_by_role('checkbox',name='Select trade 7',exact=True).check()
                    expect(comparison.get_by_role('button',name='Close remaining',exact=True)).to_be_enabled()
                    page.screenshot(path=str(ROOT/'data/test-reports/audit-orphan-selection.png'),full_page=True)
                    assert page.request.post(url+'/__test__/allow-remaining-close').ok
                    with page.expect_request(lambda request:request.url.endswith('/api/manual-trade/requests') and request.method=='POST') as remaining_request:
                        comparison.get_by_role('button',name='Close remaining',exact=True).click()
                    remaining_payload=remaining_request.value.post_data_json
                    assert remaining_payload['kind']=='close_all'
                    assert [(leg['connection'],leg['account'],leg['position_id']) for leg in remaining_payload['payload']['legs']]==[('mt5-2','101','72')]
                    expect(running).to_contain_text('No open positions',timeout=10000)
                    assert page.request.get(url+'/__test__/concurrent-state').json()['remaining']==[]
                    page.get_by_label('Order type',exact=True).select_option('limit')
                    expect(page.get_by_text('Limit price: Auto (live market)',exact=True)).to_have_count(2)
                    expect(page.get_by_label('Account 1 limit price',exact=True)).to_have_count(0)
                    with page.expect_request(lambda request:request.url.endswith('/api/manual-trade/requests') and request.method=='POST') as submitted:
                        comparison.get_by_role('button',name='Place both limits',exact=True).click()
                    payload=submitted.value.post_data_json['payload']
                    assert [leg['order_type'] for leg in payload['legs']]==['limit','limit']
                    assert all('limit_price' not in leg for leg in payload['legs'])
                    expect(page.get_by_label('Execution notifications')).to_contain_text('Limit orders placed')
                    assert not errors,errors
                    browser.close()
                print('PASS: concurrent Trade 5/7/8 closes, independent opening, scoped duplicate prevention, Close all overlap, live prices/PnL, partial exposure retained; no live broker used')
            except Exception:
                log.flush();print(Path(tmp,'server.log').read_text(encoding='utf-8')[-3500:]);raise
            finally:
                proc.terminate()
                try:proc.wait(timeout=10)
                except subprocess.TimeoutExpired:proc.kill();proc.wait()
if __name__=='__main__':run()
