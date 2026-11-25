"""Telegram delivery runs independently of MT5 polling."""
import hashlib
import json
import re
import threading
import time
from urllib.request import Request, urlopen


def send_message(settings, text):
    if not settings.get("bot_token") or not settings.get("chat_id"):
        raise ValueError("Enter bot token and chat ID first.")
    request = Request(
        f"https://api.telegram.org/bot{settings['bot_token']}/sendMessage",
        data=json.dumps({"chat_id": settings["chat_id"], "text": text}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(request, timeout=10) as response:
            result = json.load(response)
        if not result.get("ok"):
            raise ValueError("Telegram rejected the message. Check token and chat ID.")
    except Exception:
        # Network exception strings can include the token-bearing request URL.
        raise ValueError("Telegram delivery failed. Check token, chat ID and bot access.") from None


class TelegramAlerts:
    def __init__(self, config, data, feed):
        self.path = config / "telegram.json"
        self.state_path = data / "telegram_state.json"
        self.feed = feed
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.thread = None
        self.error = None
        self.last_sent = None
        self.retry_at = 0
        self.sent = self._read(self.state_path, {})

    @staticmethod
    def _read(path, default):
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default

    @staticmethod
    def _write(path, value):
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(value, indent=2), encoding="utf-8")
        temporary.replace(path)

    def settings(self):
        with self.lock:
            return self._read(self.path, {"enabled": False, "bot_token": "", "chat_id": ""})

    def public(self):
        settings = self.settings()
        return {"enabled": settings["enabled"], "chat_id": settings["chat_id"],
                "token_saved": bool(settings["bot_token"]), "error": self.error,
                "last_sent": self.last_sent}

    def save(self, enabled, bot_token, chat_id):
        with self.lock:
            old = self._read(self.path, {})
            token = bot_token.strip() or old.get("bot_token", "")
            chat_id = chat_id.strip()
            if token and not re.fullmatch(r"\d+:[A-Za-z0-9_-]+", token):
                raise ValueError("Invalid bot token.")
            if chat_id and not re.fullmatch(r"-?\d+|@[A-Za-z0-9_]+", chat_id):
                raise ValueError("Invalid chat ID.")
            if enabled and (not token or not chat_id):
                raise ValueError("Enter bot token and chat ID.")
            self._write(self.path, {"enabled": enabled, "bot_token": token, "chat_id": chat_id})
            self.error = None
            self.retry_at = 0
        self.feed.account_updated.set()

    def tick(self):
        settings = self.settings()
        snapshot = self.feed.equity_snapshot()
        if not settings["enabled"] or snapshot["health"] != "connected":
            return
        destination = hashlib.sha256((settings["bot_token"] + settings["chat_id"] + str(self.feed.history_path)).encode()).hexdigest()[:16]
        previous = dict(self.sent)
        active = {f"{destination}:{r['login']}:{r['threshold']}" for r in snapshot["accounts"]}
        self.sent = {key: value for key, value in self.sent.items() if key in active}
        pending = []
        for row in snapshot["accounts"]:
            key = f"{destination}:{row['login']}:{row['threshold']}"
            if row["status"] == "ok":
                self.sent.pop(key, None)
            elif row["status"] == "alert" and key not in self.sent and time.time() >= self.retry_at:
                fmt = lambda value: "Unavailable" if value is None else f"{value:,.2f}"
                text = (f"LOW EQUITY\nAccount: {row['login']} | equity: {fmt(row['equity'])} | "
                        f"balance: {fmt(row['balance'])} | credit: {fmt(row['credit'])}\n"
                        f"Threshold: {fmt(row['threshold'])}")
                pending.append((key, text))
        # Combine simultaneous breaches to avoid a network round trip per account.
        batches = []
        for key, text in pending:
            if not batches or len(batches[-1][1]) + len(text) + 2 > 3500:
                batches.append(([], ""))
            keys, message = batches[-1]
            keys.append(key)
            batches[-1] = (keys, message + ("\n\n" if message else "") + text)
        for keys, message in batches:
            try:
                send_message(settings, message)
                self.sent.update({key: True for key in keys})
                self.last_sent = int(time.time())
                self.error = None
                self._write(self.state_path, self.sent)
            except ValueError as exc:
                self.error = str(exc)
                self.retry_at = time.time() + 60
                break
        if self.sent != previous:
            self._write(self.state_path, self.sent)

    def _run(self):
        while not self.stop_event.is_set():
            self.feed.account_updated.clear()
            try:
                self.tick()
            except Exception:
                self.error = "Alert service error. Check saved configuration."
            self.feed.account_updated.wait(0.5)

    def start(self):
        self.thread = threading.Thread(target=self._run, daemon=True, name="telegram-alerts")
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.feed.account_updated.set()
        if self.thread:
            self.thread.join(timeout=12)
