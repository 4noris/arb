"""Isolated browser acceptance: no broker credentials, real orders or production writes."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen
from playwright.sync_api import sync_playwright, expect
from router.tests.synthetic_ui_acceptance import TestDirectory

ROOT=Path(__file__).resolve().parents[2]


def run():
    with TestDirectory(prefix="xaufut-controls-") as tmp:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1",0));port=listener.getsockname()[1]
        env=dict(os.environ,ROUTER_DATABASE_URL="sqlite:///"+str(Path(tmp)/"test.db"),ROUTER_CONNECTIONS_PATH=str(Path(tmp)/"empty.json"),ROUTER_MANUAL_LIVE_DATABASE=str(Path(tmp)/"manual.db"),ROUTER_ARBITRAGE_DATABASE=str(Path(tmp)/"arbitrage.db"),ROUTER_LOCAL_AUTO_CONNECT="1",ROUTER_OPERATOR_TOKEN="isolated-ui-test",ROUTER_VIEWER_TOKEN="isolated-viewer")
        log=open(Path(tmp)/"server.log","w",encoding="utf8")
        proc=subprocess.Popen([sys.executable,"-m","uvicorn","router.api:app","--host","127.0.0.1","--port",str(port),"--no-access-log"],cwd=ROOT,env=env,stdout=log,stderr=log,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
        url=f"http://127.0.0.1:{port}"
        try:
            for _ in range(100):
                if proc.poll() is not None:raise RuntimeError("Isolated server failed; inspect test output")
                try:
                    if urlopen(url+"/health",timeout=1).status==200:break
                except Exception:time.sleep(.1)
            else:raise RuntimeError("Isolated server startup timeout")
            with sync_playwright() as playwright:
                browser=playwright.chromium.launch(channel="chrome",headless=True)
                page=browser.new_page(viewport=dict(width=1440,height=1100),accept_downloads=True)
                errors=[];page.on("pageerror",lambda error:errors.append(str(error)))
                page.goto(url,wait_until="networkidle")
                expect(page.get_by_role('button',name='Sign in',exact=True)).to_be_visible()
                assert page.request.get(url+'/api/state').status==401
                page.get_by_label('Username',exact=True).fill('admin')
                page.get_by_label('Password',exact=True).fill('admin')
                page.get_by_role('button',name='Sign in',exact=True).click()
                expect(page.get_by_label('Access key',exact=True)).to_have_count(0)
                page.get_by_role("button",name="Safety",exact=True).click()
                page.get_by_role("heading",name="Safety",exact=True).wait_for()
                expect(page.get_by_role("group",name="Operating mode",exact=True).last.get_by_role("switch",name="Trade mode",exact=True)).to_have_attribute("aria-checked","false")
                expect(page.get_by_role("group",name="Operating mode",exact=True).last.get_by_role("switch",name="Trade mode",exact=True)).to_be_disabled()
                page.get_by_text("Accounts & advanced",exact=True).click()
                login="900000000001"
                page.get_by_role("combobox",name="MT5 account login",exact=True).fill(login)
                page.get_by_role("button",name="Use exact value: "+login,exact=True).click()
                page.get_by_label("Account label",exact=True).fill("Isolated acceptance account")
                page.get_by_label("Eligible for trade mode",exact=True).check()
                page.get_by_role("button",name="Add to draft",exact=True).click()
                page.get_by_role("button",name="Save all settings",exact=True).click()
                expect(page.get_by_text("Revision 1 / Saved settings",exact=True)).to_be_visible()
                page.wait_for_function("!document.body.innerText.includes('Settings changed in another session.')")
                page.get_by_role("button",name="Risk",exact=True).click()
                page.get_by_label("Global max order lots",exact=True).fill("2")
                page.get_by_role("button",name="Save all settings",exact=True).click()
                expect(page.get_by_text("Revision 2 / Saved settings",exact=True)).to_be_visible()
                page.wait_for_function("!document.body.innerText.includes('Settings changed in another session.')")
                page.get_by_role("button",name="Symbol",exact=True).click()
                page.get_by_label("Symbol eligible for trade mode",exact=True).check()
                page.get_by_role("button",name="Save all settings",exact=True).click()
                expect(page.get_by_text("Revision 3 / Saved settings",exact=True)).to_be_visible()
                page.wait_for_function("!document.body.innerText.includes('Settings changed in another session.')")
                with page.expect_download() as download:
                    page.get_by_role("button",name="Export settings",exact=True).click()
                exported=json.loads(Path(download.value.path()).read_text(encoding="utf8"))
                assert exported["config"]["risk"]["max_order_lots"]=="2"
                assert "password" not in json.dumps(exported)
                page.reload(wait_until="networkidle")
                page.get_by_role("button",name="Safety",exact=True).click()
                page.get_by_text("Accounts & advanced",exact=True).click()
                expect(page.get_by_text("Revision 3 / Saved settings",exact=True)).to_be_visible()
                expect(page.get_by_role("cell",name="Isolated acceptance account",exact=False)).to_be_visible()
                expect(page.get_by_role("switch",name="Emergency stop",exact=True)).to_have_attribute("aria-checked","true")
                page.get_by_role("switch",name="Emergency stop",exact=True).click()
                expect(page.get_by_role("switch",name="Emergency stop",exact=True)).to_have_attribute("aria-checked","false")
                expect(page.get_by_role("group",name="Operating mode",exact=True).last.get_by_role("switch",name="Trade mode",exact=True)).to_have_attribute("aria-checked","false")
                page.get_by_role("switch",name="Emergency stop",exact=True).click()
                expect(page.get_by_role("switch",name="Emergency stop",exact=True)).to_have_attribute("aria-checked","true")
                page.set_viewport_size(dict(width=390,height=844))
                assert page.evaluate("document.documentElement.scrollWidth<=window.innerWidth"),"Mobile overflow"
                assert not errors,errors
                page.get_by_role('button',name='Lock',exact=True).click()
                expect(page.get_by_role('button',name='Sign in',exact=True)).to_be_visible()
                assert page.request.get(url+'/api/state').status==401
                browser.close()
            print("PASS: isolated UI disabled mode readiness, account/risk/symbol save, reload persistence, secret-free export, read-mode stop and mobile layout")
        finally:
            proc.terminate()
            try:proc.wait(timeout=10)
            except subprocess.TimeoutExpired:proc.kill();proc.wait(timeout=5)
            log.close()


if __name__=="__main__":run()
