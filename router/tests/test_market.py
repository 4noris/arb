import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from router.market import LiveMarket
from router.connections import ConnectionSettings
from router.bridge_live import BridgeLive


class MarketTests(unittest.TestCase):
    def setUp(self):
        self.now=1000
        self.config=dict(spot_provider="SPOT",spot_symbol="SPOT_GOLD",future_provider="FUT",future_symbol="GOLD_DEC")
        self.market=LiveMarket(self.config,clock=lambda:self.now,monotonic=lambda:self.now)

    def tick(self,feed,provider,symbol,bid,ask,stamp="source-time"):
        self.market.ingest(dict(type="price",feed=feed,provider=provider,symbol=symbol,bid=bid,ask=ask,source_time=stamp))

    def populate(self):
        self.tick("providerPrices","SPOT","SPOT_GOLD","3000","3001")
        self.tick("providerPrices","FUT","GOLD_DEC","2999","3000")
        self.tick("basePrices","HUB","XAUFUT","2999","3001")

    def test_missing_quotes_are_null_not_simulated(self):
        state=self.market.snapshot(False)
        self.assertEqual(state["quotes"],dict(hub=None,spot=None,future=None))
        self.assertEqual(state["expected"],dict(bid=None,ask=None))
        self.assertFalse(state["receiving"])
        self.assertEqual(state["mode"],"real")

    def test_exact_lp_and_symbol_mapping(self):
        self.tick("providerPrices","OTHER","SPOT_GOLD",1,2)
        self.assertIsNone(self.market.snapshot(True)["quotes"]["spot"])
        self.populate()
        state=self.market.snapshot(True)
        self.assertEqual(state["expected"],dict(bid="2999",ask="3001"))
        self.assertTrue(state["receiving"])
        self.assertFalse(state["mismatch"])
        self.assertFalse(state["execution_ready"])

    def test_stale_disconnect_and_duplicate_snapshot(self):
        self.populate()
        self.now+=3
        self.populate()
        self.assertTrue(self.market.snapshot(True)["quotes"]["spot"]["stale"])
        self.assertFalse(self.market.snapshot(True)["receiving"])
        self.now=1001
        self.assertFalse(self.market.snapshot(False)["receiving"])
        self.assertTrue(self.market.snapshot(False)["quotes"]["spot"]["stale"])

    def test_cross_and_mismatch_are_visible_without_enabling_execution(self):
        self.populate()
        self.tick("providerPrices","FUT","GOLD_DEC","3002","3003")
        state=self.market.snapshot(True)
        self.assertTrue(state["crossed"])
        self.assertTrue(state["mismatch"])
        self.assertFalse(state["execution_ready"])

    def test_nonfinite_and_invalid_prices_are_ignored(self):
        for bad in ("NaN","Infinity","-1","bad",None):
            self.tick("providerPrices","SPOT","SPOT_GOLD",bad,3001)
            self.assertIsNone(self.market.snapshot(True)["quotes"]["spot"])

    def test_reconfiguration_clears_old_source_prices(self):
        self.populate()
        self.market.configure(self.config|dict(future_symbol="GOLD_NEXT"))
        self.assertIsNone(self.market.snapshot(True)["quotes"]["future"])

    def test_bridge_subscriptions_receive_saved_names_without_changing_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/"settings.json")
            original=settings.read().get("bridge",{}).copy()
            settings.save("market",self.config)
            bridge=BridgeLive(settings)
            self.assertEqual(bridge.market.config["future_symbol"],"GOLD_DEC")
            self.assertFalse(bridge.market_state()["receiving"])
            self.assertEqual(settings.read().get("bridge",{}),original)

    def test_authenticated_source_settings_validation(self):
        from fastapi.testclient import TestClient
        import router.api as api
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/"settings.json")
            bridge=Mock()
            with patch.object(api,"settings",settings),patch.object(api,"bridge",bridge),patch.object(api,"audit_change"),patch.dict("os.environ",{"ROUTER_OPERATOR_TOKEN":"unit-only"}):
                client=TestClient(api.app)
                self.assertEqual(client.post("/api/market/settings",json=self.config).status_code,401)
                response=client.post("/api/market/settings",json=self.config,headers={"Authorization":"Bearer unit-only"})
                self.assertEqual(response.status_code,200)
                self.assertEqual(settings.read()["market"]["future_symbol"],"GOLD_DEC")
                bridge.settings_changed.assert_called_once()
                for tolerance in ("NaN","-1","Infinity","bad"):
                    response=client.post("/api/market/settings",json=self.config|dict(tolerance=tolerance),headers={"Authorization":"Bearer unit-only"})
                    self.assertEqual(response.status_code,422)

if __name__=="__main__":unittest.main()
