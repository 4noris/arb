# MT5 synthetic bridge

Dashboard access requires sign-in: username `admin`, password `admin`. The **Lock** button signs out and revokes the browser session. Sessions expire after eight hours and are invalidated on service restart. Set `ROUTER_LOGIN_USER` and `ROUTER_LOGIN_PASSWORD` in the service environment to override these defaults. Existing bearer API credentials and the dedicated native-feeder token retain their separate access controls. Credentials, tokens and runtime databases must remain outside Git.

Live two-account execution, account-specific symbol search, hedge P&L and the Cross-LP Arbitrage dashboard are described in [Dual Trade](docs/DUAL_TRADE.md) and [Cross-LP math and execution limits](docs/CROSS_LP_ARBITRAGE.md). Automatic LP execution remains gated by verified venue capabilities.

**Install on your MT5 server:** [Windows server setup, Git pull/push and troubleshooting](docs/SERVER_INSTALL.md). The installer builds the UI/SDK connectors, deploys the feeder, saves native output mode and starts the router on the same machine as MT5.

Native Gateway API TOB feeder staging build: [native/README.md](native/README.md). The live bridge continues using Manager output by default. The watchdog now retains seven days of SDK daily diagnostic logs; audit history and MT5 caches are preserved. Retired code cleanup is recorded in [CLEANUP.md](CLEANUP.md).

Open **http://127.0.0.1:8091**. The bridge UI has Symbols, Connections and Safety only. Independent LP bid/ask mapping, persistent subscriptions, reconnect handling and a guarded opt-in MT5 tick adapter are described in [router/README.md](router/README.md). All-client position polling is removed from this bridge runtime.

The C# dual-leg engine is in [bridge/](bridge/README.md). Live execution, MT5 server symbol creation and automatic client-subscription detection remain unverified; this is not production-certified. Existing connection settings and history are preserved. The original markup app and retired router UI are archived under `legacy/`.

# MT5 P&L dashboard

An independent live MT5 monitoring and routing configuration service is available in [router/README.md](router/README.md). It preserves this reporting application and runs separately on port 8091. Bridge connection settings are manual; LP execution requires verified integration.

Risk Monitor, Equity Alerts, Setting, and Historical P&L. Credentials stay on the server.

## Run

```powershell
.\run_backend.ps1
```

Open http://127.0.0.1:8080. The launcher restarts the backend after an exit and uses the installed Python when `.venv` lacks MT5Manager. For remote access, set `DASHBOARD_USER` and `DASHBOARD_PASSWORD`, use a TLS reverse proxy, and keep port 8080 on loopback.

## Files

```text
app.py, live_feed.py, reporting_core.py  Backend and reporting
telegram_alerts.py, paths.py            Notifications and paths
static/                                Dashboard, scripts, API docs
config/                                Managers, thresholds, Telegram, rules
data/                                  Manager history and alert state
tests/                                 Regression tests
logs/, bases/                          Runtime logs and MT5 cache
legacy/                                Archived tracker and old config
run_backend.ps1, supervisor.py          Launchers
```

Keep the MT5 DLL in the project root. `.venv` holds local dependencies. Configuration files with credentials are excluded from version control. Select the manager in `config/backend_manager.txt` or the `PNL_MANAGER` environment variable; credentials are in `config/managers.json`.

## Equity alerts

Open **Equity Alerts**, enter the account and threshold, and save. **Edit** updates an account; **Remove** stops monitoring it. Settings are saved in `config/equity_thresholds.json`. Equity scans target a 250 ms interval, including accounts with no positions. Monitored accounts are fetched in batches of up to 100. MT5 response time and the periodic position refresh can extend a scan cycle. Thresholds use the account's native currency. Equity strictly below the threshold triggers an alert; equality clears it. Missing or stale data shows unavailable. Review thresholds when changing the active manager.

## Telegram

In **Setting**, enter the bot token and chat ID, enable alerts, and save. Create the bot with @BotFather and start a chat with it or add it to the destination group. **Send test** saves the form and sends a test message. A blank token retains the saved token; it is never returned to the browser. Credentials are saved in `config/telegram.json`.

Telegram delivery runs while the backend is running, even with the browser closed. Fresh scans wake Telegram delivery immediately. Simultaneous breaches are combined into messages. One notification is sent per breach; recovery rearms the account. Successful delivery state survives restarts. Failed sends retry after 60 seconds; delivery errors appear when Setting is loaded. An interruption immediately after sending can cause a repeated message on restart.

Delivery uses Telegram's official [sendMessage API](https://core.telegram.org/bots/api#sendmessage).

## Verification

Use a Python environment with the project dependencies:

```powershell
python -m unittest discover -s tests
python -m unittest reporting_core.BusinessLogicTests
```

`/health` reports MT5 freshness. History lives in `data/manager_pnl_history_*.csv`, separately per manager. Historical reports use UTC end-of-day equity and deal movements. Missing values remain unavailable. Historical equity-based P&L and live floating P&L are separate measures and must not be added together. Reports are held in memory for one hour for export. To survive reboot, run the backend under a dedicated Windows service account.

## Historical report filters

The summary-deal period is selected automatically from the equity dates: the day after opening equity through the closing equity date (UTC). A same-day report uses that same day for deals. Clear **Auto-select summary dates** to enter a custom deal period; custom periods are flagged as potentially unreconciled.

The group search accepts comma-separated names and masks. `*` selects every group; `real*` selects names beginning with `real`; `*,!demo*,!test*` selects all except demo and test groups. Matching is case-insensitive and `?` matches one character. The selected group list shows exactly which groups the report will include.

## Historical analytics

After a report runs, select one account currency to review winners and losers, broker P&L by group, equity snapshots, funding mix and trend, posted charges, and data-quality counts. Rankings use accounts with complete source amounts. Closed-trade P/L and posted charges are reference figures already reflected in equity-based P&L; they are never added to the P&L total. A missing amount remains unavailable rather than being treated as zero.
