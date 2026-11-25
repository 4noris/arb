"""Read-only, server-side MT5 Manager live position feed."""
import csv
import json
import hashlib
import math
import threading
import time
from collections import deque
from pathlib import Path

from reporting_core import MT5Manager, connect_manager


def number(value, default=None):
    try:
        value = float(value)
        return value if math.isfinite(value) else default
    except (TypeError, ValueError, OverflowError):
        return default


def position_record(position):
    """Map native MTPosition fields to the existing browser contract."""
    ticket = int(position.Position)
    login = int(position.Login)
    profit = number(position.Profit)
    swap = number(position.Storage)
    if ticket <= 0 or login <= 0 or profit is None or swap is None:
        raise ValueError("Native position is missing ticket, login, profit or swap")
    volume_ext = number(getattr(position, "VolumeExt", None))
    volume = volume_ext / 100_000_000 if volume_ext is not None else number(position.Volume, 0) / 10_000
    return {"position_id": ticket, "login": login, "symbol": str(position.Symbol),
            "action": int(position.Action), "volume": volume,
            "open_price": number(position.PriceOpen, 0), "current_price": number(position.PriceCurrent, 0),
            "sl": number(position.PriceSL, 0), "tp": number(position.PriceTP, 0),
            "profit": profit, "swap": swap, "digits": int(position.Digits),
            "contract_size": number(position.ContractSize, 0),
            "open_time": int(position.TimeCreate)}


class ManagerFeed:
    def __init__(self, root: Path, credentials, thresholds_path=None):
        self.root = root
        self.thresholds_path = thresholds_path or root / "equity_thresholds.json"
        self.credentials = credentials
        cfg = credentials()
        key = f"{cfg['server']}:{cfg['login']}".encode()
        self.history_path = root / f"manager_pnl_history_{hashlib.sha256(key).hexdigest()[:12]}.csv"
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.account_updated = threading.Event()
        self.thread = None
        self.rows = []
        self.accounts = []
        self.version = 0
        self.server_time = 0
        self.last_success = 0.0
        self.equity_last_success = 0.0
        self.equity_error = "Connecting to MT5"
        self.equity_scan_ms = None
        self.equity_interval = 0.25
        self.error = "Connecting to MT5"
        self.started_at = int(time.time())
        self.utc_offset = 0
        self.points = deque(maxlen=8640)
        self._load_history()

    def _load_history(self):
        if not self.history_path.exists():
            return
        with self.history_path.open(newline="", encoding="utf-8") as stream:
            for row in csv.DictReader(stream):
                try:
                    self.points.append({"t": int(row["timestamp"]), "profit": float(row["profit"]),
                                        "swap": float(row["swap"]), "positions": int(row["positions"])})
                except (KeyError, TypeError, ValueError):
                    continue
        if self.points:
            self.started_at = self.points[0]["t"]

    def start(self):
        self.thread = threading.Thread(target=self._run, name="mt5-manager-feed", daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.account_updated.set()
        if self.thread:
            self.thread.join(timeout=5)

    def _record_history(self, stamp, rows):
        profit = math.fsum(row["profit"] for row in rows)
        swap = math.fsum(row["swap"] for row in rows)
        point = {"t": stamp, "profit": profit, "swap": swap, "positions": len(rows)}
        if self.points and stamp - self.points[-1]["t"] < 10:
            return
        path_exists = self.history_path.exists()
        with self.history_path.open("a", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            if not path_exists:
                writer.writerow(["timestamp", "profit", "swap", "positions"])
            writer.writerow([stamp, profit, swap, len(rows)])
        self.points.append(point)

    def _run(self):
        while not self.stop_event.is_set():
            api = None
            try:
                cfg = self.credentials()
                api, error = connect_manager(cfg["server"], cfg["login"], cfg["password"])
                if error:
                    raise RuntimeError(error)
                next_positions = 0.0
                while not self.stop_event.is_set():
                    cycle_started = time.monotonic()
                    accounts = self.poll_equity(api)
                    with self.lock:
                        self.accounts = accounts
                        self.equity_last_success = time.time()
                        self.equity_error = ""
                        self.equity_scan_ms = round((time.monotonic() - cycle_started) * 1000, 1)
                    self.account_updated.set()
                    if time.monotonic() < next_positions:
                        self.stop_event.wait(max(0, self.equity_interval - (time.monotonic() - cycle_started)))
                        continue
                    native = api.PositionRequestByGroup("*")
                    if native is None:
                        raise RuntimeError("MT5 position request failed")
                    rows = [position_record(position) for position in native]
                    stamp = int(api.TimeServer())
                    if stamp <= 0:
                        raise RuntimeError("MT5 server time unavailable")
                    with self.lock:
                        self.rows = rows
                        self.server_time = stamp
                        self.utc_offset = round((stamp - time.time()) / 3600) * 3600
                        self.last_success = time.time()
                        self.error = ""
                        self.version += 1
                        self._record_history(stamp, rows)
                    next_positions = time.monotonic() + 2
                    self.stop_event.wait(max(0, self.equity_interval - (time.monotonic() - cycle_started)))
            except Exception as exc:
                with self.lock:
                    self.error = str(exc)
                    self.equity_error = str(exc)
                self.account_updated.set()
                self.stop_event.wait(5)
            finally:
                if api is not None:
                    try:
                        api.Disconnect()
                    except Exception:
                        pass

    def snapshot(self):
        with self.lock:
            return {"positions": list(self.rows), "total": len(self.rows), "ts": self.server_time}, self.version

    def poll_equity(self, api):
        path = self.thresholds_path
        thresholds = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        accounts = {}
        bulk = getattr(api, "UserAccountRequestByLogins", None)
        if thresholds and bulk is not None:
            # One request per group of 100 accounts rather than one per account.
            logins = [int(login) for login in thresholds]
            for offset in range(0, len(logins), 100):
                native = bulk(logins[offset:offset + 100])
                if native is None or native is False:
                    raise RuntimeError("MT5 equity request failed")
                accounts.update({int(account.Login): account for account in native})
        result = []
        for login, threshold in thresholds.items():
            row = {"login": int(login), "threshold": threshold, "equity": None,
                   "balance": None, "credit": None, "status": "unavailable"}
            try:
                account = accounts.get(int(login)) if bulk is not None else api.UserAccountRequest(int(login))
                if account is not None and account is not False:
                    for field in ("equity", "balance", "credit"):
                        row[field] = number(getattr(account, field.title(), None))
                    if row["equity"] is not None:
                        row["status"] = "alert" if row["equity"] < threshold else "ok"
            except Exception:
                pass
            result.append(row)
        return result

    def equity_snapshot(self):
        with self.lock:
            age = time.time() - self.equity_last_success if self.equity_last_success else None
            return {"accounts": [dict(row) for row in self.accounts], "health": self.health_unlocked(),
                    "scan_interval_ms": int(self.equity_interval * 1000),
                    "scan_duration_ms": self.equity_scan_ms,
                    "last_update_age": round(age, 3) if age is not None else None,
                    "error": self.equity_error or None}

    def health_unlocked(self):
        age = time.time() - self.equity_last_success if self.equity_last_success else None
        return "connected" if age is not None and age < 3 and not self.equity_error else "unavailable"

    def health(self):
        with self.lock:
            age = time.time() - self.last_success if self.last_success else None
            return {"mt5": "connected" if age is not None and age < 10 else "stale" if self.last_success else "connecting",
                    "positions": len(self.rows), "symbols": len({row["symbol"] for row in self.rows}),
                    "server_time": self.server_time, "last_update_age": round(age, 1) if age is not None else None,
                    "error": self.error or None}

    def history(self, since=None):
        with self.lock:
            return {"points": [point for point in self.points if since is None or point["t"] >= since],
                    "started_at": self.started_at, "interval": 10,
                    "server_time": self.server_time, "utc_offset": self.utc_offset}
