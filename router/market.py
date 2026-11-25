"""Read-only FXCubic quote cache. Never generates or backfills market prices."""
from decimal import Decimal, InvalidOperation
import threading
import time

DEFAULT_SOURCES = dict(symbol="XAUFUT", spot_provider="", spot_symbol="", future_provider="", future_symbol="", max_age_ms=2000, tolerance="0.01")


class LiveMarket:
    def __init__(self, config=None, clock=time.time, monotonic=time.monotonic):
        self.lock = threading.RLock()
        self.clock, self.monotonic = clock, monotonic
        self.configure(config or {})

    def configure(self, config):
        with self.lock:
            self.config = {key: config.get(key, value) for key, value in DEFAULT_SOURCES.items()}
            self.quotes = {}
            self.identities = {}

    def ingest(self, event):
        if event.get("type") != "price":
            return
        with self.lock:
            c = self.config
            if event.get("feed") == "basePrices" and event.get("symbol") == c["symbol"]:
                source = "hub"
            elif event.get("feed") == "providerPrices":
                pair = (event.get("provider"), event.get("symbol"))
                if pair == (c["spot_provider"], c["spot_symbol"]) and all(pair):
                    source = "spot"
                elif pair == (c["future_provider"], c["future_symbol"]) and all(pair):
                    source = "future"
                else:
                    return
            else:
                return
            try:
                bid, ask = Decimal(str(event["bid"])), Decimal(str(event["ask"]))
                if not bid.is_finite() or not ask.is_finite() or bid <= 0 or ask <= 0:
                    return
            except (KeyError, InvalidOperation, ValueError):
                return
            identity = (str(bid), str(ask), str(event.get("source_time")))
            if self.identities.get(source) == identity:
                return  # replayed/identical snapshots never refresh freshness
            self.identities[source] = identity
            self.quotes[source] = dict(bid=str(bid), ask=str(ask), provider=event.get("provider"), symbol=event.get("symbol"), source_time=event.get("source_time"), received_at=self.clock(), observed=self.monotonic())

    def snapshot(self, connected):
        with self.lock:
            c = dict(self.config)
            quotes = {}
            for source in ("hub", "spot", "future"):
                q = self.quotes.get(source)
                if q is None:
                    quotes[source] = None
                    continue
                age = max(0, round((self.monotonic() - q["observed"]) * 1000))
                quotes[source] = {key: value for key, value in q.items() if key != "observed"} | dict(age_ms=age, stale=not connected or age > c["max_age_ms"])
            spot, future, hub = (quotes[key] for key in ("spot", "future", "hub"))
            configured = all(c[key] for key in ("spot_provider", "spot_symbol", "future_provider", "future_symbol"))
            current = connected and configured and all(quotes[key] and not quotes[key]["stale"] for key in quotes)
            expected = dict(bid=future["bid"] if future else None, ask=spot["ask"] if spot else None)
            crossed = Decimal(expected["bid"]) >= Decimal(expected["ask"]) if all(expected.values()) else None
            mismatch = (abs(Decimal(hub["bid"]) - Decimal(expected["bid"])) > Decimal(c["tolerance"]) or abs(Decimal(hub["ask"]) - Decimal(expected["ask"])) > Decimal(c["tolerance"])) if hub and all(expected.values()) else None
            reason = "Enter the LP provider and symbol names" if not configured else "Connect the Hub API" if not connected else "Waiting for source quotes" if any(q is None for q in quotes.values()) else "Quotes are stale" if not current else "Crossed or locked quote" if crossed else "Published quote differs from sources" if mismatch else "Receiving quotes"
            return dict(config=c, quotes=quotes, expected=expected, crossed=crossed, mismatch=mismatch, receiving=current, reason=reason, execution_ready=False, mode="real", timestamp_verified=False)
