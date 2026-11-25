"""Integrated MT5 reporting server. Run with uvicorn app:app."""
import asyncio
import io
import json
import os
import re
import secrets
import time
import uuid
from datetime import date, timedelta

import pandas as pd
from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, Query, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool
from starlette.requests import HTTPConnection
from live_feed import ManagerFeed
from paths import ROOT, CONFIG, DATA, STATIC
from telegram_alerts import TelegramAlerts, send_message

from reporting_core import (MT5_IMPORT_ERROR, MT5Manager, aggregate_summary, apply_book_mode,
                            build_report, connect_manager, csv_export, excel_export,
                            load_managers, request_groups)

app = FastAPI(title="MT5 P&L Reporting", docs_url=None, redoc_url=None)
_reports = {}
_sessions = {}
_feed = None
_telegram = None


def authorized(request: Request):
    session = request.cookies.get("pnl_session", "")
    if session in _sessions and _sessions[session] > time.time():
        return True
    user, password = os.getenv("DASHBOARD_USER"), os.getenv("DASHBOARD_PASSWORD")
    if not user or not password:
        if request.client and request.client.host in {"127.0.0.1", "::1"}:
            return True
        raise HTTPException(503, "Set DASHBOARD_USER and DASHBOARD_PASSWORD for remote access")
    import base64
    try:
        scheme, encoded = request.headers.get("authorization", "").split(" ", 1)
        supplied = base64.b64decode(encoded, validate=True).decode() if scheme.lower() == "basic" else ""
    except (ValueError, UnicodeError):
        supplied = ""
    if not secrets.compare_digest(supplied, f"{user}:{password}"):
        raise HTTPException(401, "Authentication required", headers={"WWW-Authenticate": 'Basic realm="MT5 PnL"'})
    return True


@app.middleware("http")
async def no_cache(request, call_next):
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


@app.get("/")
def dashboard(_: bool = Depends(authorized)):
    response = FileResponse(STATIC / "ui.html")
    session = secrets.token_urlsafe(32)
    _sessions[session] = time.time() + 12 * 3600
    response.set_cookie("pnl_session", session, httponly=True, secure=False, samesite="strict", max_age=12 * 3600)
    return response


@app.get("/API.html")
def api_documentation(_: bool = Depends(authorized)):
    return FileResponse(STATIC / "API.html")


@app.get("/report.js")
def report_script(_: bool = Depends(authorized)):
    return FileResponse(STATIC / "report.js", media_type="text/javascript")


def current_feed():
    if _feed is None:
        raise HTTPException(503, "MT5 feed is starting")
    return _feed


@app.on_event("startup")
async def start_feed():
    global _feed, _telegram
    _feed = ManagerFeed(DATA, active_manager_credentials, CONFIG / "equity_thresholds.json")
    _feed.start()
    _telegram = TelegramAlerts(CONFIG, DATA, _feed)
    _telegram.start()


@app.on_event("shutdown")
async def stop_feed():
    if _telegram is not None:
        await asyncio.to_thread(_telegram.stop)
    if _feed is not None:
        await asyncio.to_thread(_feed.stop)


@app.post("/positions")
async def positions(_: bool = Depends(authorized)):
    feed = current_feed()
    if feed.health()["mt5"] != "connected":
        raise HTTPException(503, "MT5 position feed is connecting or stale")
    return feed.snapshot()[0]


@app.get("/pnlhistory")
async def pnlhistory(from_: int | None = Query(None, alias="from"), _: bool = Depends(authorized)):
    return current_feed().history(from_)


@app.get("/health")
async def health(_: bool = Depends(authorized)):
    return current_feed().health()


class EquityThreshold(BaseModel):
    login: int = Field(gt=0)
    threshold: float = Field(allow_inf_nan=False)


@app.get("/api/equity-alerts")
def equity_alerts(_: bool = Depends(authorized)):
    path = CONFIG / "equity_thresholds.json"
    return {**current_feed().equity_snapshot(),
            "thresholds": json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}}


@app.post("/api/equity-alerts")
def save_equity_threshold(item: EquityThreshold, _: bool = Depends(authorized)):
    path = CONFIG / "equity_thresholds.json"
    with current_feed().lock:
        data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        data[str(item.login)] = item.threshold
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(data, indent=2), encoding="utf-8")
        temporary.replace(path)
    return {"saved": True}


@app.delete("/api/equity-alerts/{login}")
def delete_equity_threshold(login: int, _: bool = Depends(authorized)):
    path = CONFIG / "equity_thresholds.json"
    with current_feed().lock:
        data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        data.pop(str(login), None)
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(data, indent=2), encoding="utf-8")
        temporary.replace(path)
    return {"deleted": True}


@app.get("/equity-alerts.js")
def equity_script(_: bool = Depends(authorized)):
    return FileResponse(STATIC / "equity-alerts.js", media_type="text/javascript")


class TelegramInput(BaseModel):
    enabled: bool = False
    bot_token: str = Field(default="", max_length=256)
    chat_id: str = Field(default="", max_length=100)


@app.get("/api/settings/telegram")
def telegram_settings(_: bool = Depends(authorized)):
    return _telegram.public()


@app.post("/api/settings/telegram")
def save_telegram(item: TelegramInput, _: bool = Depends(authorized)):
    try:
        _telegram.save(item.enabled, item.bot_token, item.chat_id)
    except ValueError as exc:
        raise HTTPException(422, str(exc))
    return _telegram.public()


@app.post("/api/settings/telegram/test")
def test_telegram(_: bool = Depends(authorized)):
    try:
        send_message(_telegram.settings(), "P&L Control: Telegram alerts connected.")
    except ValueError as exc:
        raise HTTPException(422, str(exc))
    return {"sent": True}


@app.websocket("/ws")
async def websocket_feed(websocket: WebSocket):
    try:
        authorized(HTTPConnection(websocket.scope))
    except HTTPException:
        await websocket.close(code=1008)
        return
    feed = current_feed()
    await websocket.accept()

    async def receive():
        while True:
            await websocket.receive_text()  # Browser heartbeat; no command channel.

    async def publish():
        snapshot, version = feed.snapshot()
        await websocket.send_json({"event": "snapshot", "data": snapshot})
        last_snapshot = time.monotonic()
        while True:
            await asyncio.sleep(1)
            current, new_version = feed.snapshot()
            if new_version != version:
                await websocket.send_json({"event": "pnl", "data": [
                    {"position_id": row["position_id"], "profit": row["profit"],
                     "current_price": row["current_price"]} for row in current["positions"]]})
                version = new_version
            if time.monotonic() - last_snapshot >= 5:
                await websocket.send_json({"event": "snapshot", "data": current})
                last_snapshot = time.monotonic()

    tasks = [asyncio.create_task(receive()), asyncio.create_task(publish())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except WebSocketDisconnect:
        pass
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


class ReportInput(BaseModel):
    groups: list[str] = Field(default_factory=list)
    group_filter: str = ""
    logins: list[int] = Field(default_factory=list)
    opening: date
    closing: date
    flow_start: date | None = None
    flow_end: date | None = None
    book_mode: str = "B-Book"
    allow_live: bool = False


def active_manager_credentials():
    name = os.getenv("PNL_MANAGER") or (CONFIG / "backend_manager.txt").read_text(encoding="utf-8").strip()
    managers, error = load_managers()
    if error:
        raise HTTPException(500, error)
    if name not in managers:
        raise HTTPException(503, "Configured reporting manager is unavailable")
    return managers[name]


@app.get("/api/managers")
def manager_status(_: bool = Depends(authorized)):
    cfg = active_manager_credentials()
    return {"configured": True, "mt5_available": MT5Manager is not None,
            "mt5_error": MT5_IMPORT_ERROR if MT5Manager is None else None}


def with_manager(action):
    cfg = active_manager_credentials()
    api, error = connect_manager(cfg["server"], cfg["login"], cfg["password"])
    if error:
        raise HTTPException(502, error)
    try:
        return action(api)
    finally:
        if hasattr(api, "Disconnect"):
            api.Disconnect()


@app.get("/api/groups")
async def groups(_: bool = Depends(authorized)):
    def get(api):
        result, error = request_groups(api)
        if error:
            raise HTTPException(502, error)
        return {"groups": result}
    return await run_in_threadpool(with_manager, get)


def frame_rows(frame):
    return json.loads(frame.to_json(orient="records", date_format="iso"))


def resolve_group_filter(expression: str, available: list[str]) -> list[str]:
    """Resolve comma-separated MT5 group masks; ! masks exclude matches."""
    if len(expression) > 1000:
        raise ValueError("Group filter is too long")
    tokens = [part.strip() for part in expression.split(",") if part.strip()]
    if not tokens:
        return []
    include = [token for token in tokens if not token.startswith("!")]
    exclude = [token[1:].strip() for token in tokens if token.startswith("!")]
    if any(not token for token in exclude):
        raise ValueError("An exclusion needs a group name or pattern after !")

    def matches(name: str, pattern: str) -> bool:
        glob = "".join(".*" if char == "*" else "." if char == "?" else re.escape(char)
                       for char in pattern)
        return re.fullmatch(glob, name, flags=re.IGNORECASE) is not None

    return [name for name in available
            if (not include or any(matches(name, pattern) for pattern in include))
            and not any(matches(name, pattern) for pattern in exclude)]


@app.post("/api/report")
async def report(payload: ReportInput, _: bool = Depends(authorized)):
    if payload.book_mode not in {"A-Book", "B-Book"}:
        raise HTTPException(422, "Invalid book mode")
    if not payload.groups and not payload.group_filter.strip():
        raise HTTPException(422, "Select at least one group")
    flow_start = payload.flow_start or (payload.opening + timedelta(days=1) if payload.opening != payload.closing else payload.opening)
    flow_end = payload.flow_end or payload.closing
    def generate(api):
        chosen_groups = payload.groups
        if payload.group_filter.strip():
            available, error = request_groups(api)
            if error:
                raise HTTPException(502, error)
            matching = resolve_group_filter(payload.group_filter, available)
            chosen_groups = [group for group in matching if group in set(payload.groups)] if payload.groups else matching
            if not chosen_groups:
                raise ValueError("No groups match the filter and selection")
        return build_report(api, chosen_groups, payload.opening, payload.closing,
                            flow_start, flow_end, allow_live=payload.allow_live,
                            selected_logins=payload.logins or None)
    try:
        result = await run_in_threadpool(with_manager, generate)
        result["accounts"] = apply_book_mode(result["accounts"], payload.book_mode)
        result["book_mode"] = payload.book_mode
        summary = aggregate_summary(result["accounts"], result["coverage"], result["aligned"])
        available = aggregate_summary(result["accounts"], result["coverage"], result["aligned"], complete_only=True)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    report_id = uuid.uuid4().hex
    _reports[report_id] = (time.time(), result, summary, available)
    for key, value in list(_reports.items()):
        if time.time() - value[0] > 3600:
            del _reports[key]
    return {"id": report_id, "accounts": frame_rows(result["accounts"]),
            "summary": frame_rows(summary), "available_summary": frame_rows(available),
            "group_summary": frame_rows(pd.concat([
                aggregate_summary(group_frame, result["coverage"], result["aligned"]).assign(Group=group)
                for group, group_frame in result["accounts"].groupby("Group")
            ], ignore_index=True)) if not result["accounts"].empty else [],
            "audit": frame_rows(result["audit"]), "diagnostics": frame_rows(result["diagnostics"]),
            "warnings": result["warnings"], "coverage": result["coverage"],
            "aligned": result["aligned"], "generated": result["generated"]}


@app.get("/api/report/{report_id}/export/{kind}")
def export(report_id: str, kind: str, _: bool = Depends(authorized)):
    entry = _reports.get(report_id)
    if not entry or time.time() - entry[0] > 3600:
        raise HTTPException(404, "Report expired; run it again")
    _, report, summary, available = entry
    frames = {"accounts": report["accounts"], "summary": summary,
              "available": available, "deals": report["audit"],
              "diagnostics": report["diagnostics"]}
    if kind == "excel":
        data, mime, extension = excel_export(report, summary), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "xlsx"
    elif kind in frames:
        data, mime, extension = csv_export(frames[kind]), "text/csv; charset=utf-8", "csv"
    else:
        raise HTTPException(404, "Unknown export")
    return Response(data, media_type=mime, headers={"Content-Disposition": f'attachment; filename="mt5_{kind}_{report_id[:8]}.{extension}"'})
