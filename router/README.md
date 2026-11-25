# MT5 synthetic bridge

Local UI: http://127.0.0.1:8091

Three screens: **Symbols**, **Connections**, **Safety**. The all-client position/overview/allocation/activity screens are retired. The bridge runtime no longer fetches all positions, scans account/group directories on timers, or serializes portfolio/hedge ledgers for the browser. Existing records and encrypted connection settings are preserved; the unrelated reporting application is unchanged.

## What works and what remains blocked

| Capability | Current implementation |
| --- | --- |
| Synthetic creation | Select an existing MT5 symbol from its live directory, then save bid/ask mappings. Typed names outside the directory cannot be selected, and the backend verifies the exact target on MT5 before enabling its feed. This does not create a server symbol. |
| Independent bid/ask mapping | Each side independently selects provider, source symbol and LP bid/ask field. |
| Subscriptions | Explicit bridge subscriptions persist and restore after Hub logon. Shared provider/symbol subscriptions are deduplicated. Changes do not require disconnecting a healthy session. |
| Real LP prices | SDK callbacks -> bounded output -> latest-quote cache. No generated prices. |
| MT5 tick output | Opt-in native `ManagerAPI.TickAdd(MTTick)` adapter to an existing server symbol, with timestamp, freshness and cross/rounding guards. The new-symbol form defaults Live feed to On; saving a complete, verified mapping arms source subscriptions and tick output together. Existing saved switches are preserved. Live XAUFUT tick output and server readback were subsequently verified after the operator configured the feed. A separate Manager connection confirmed changing bid/ask values. MT5 terminal/group-specific delivery is still unverified. |
| MT5 client subscription detection | Unavailable: the supplied Manager integration does not establish a server/gateway callback for a client's Market Watch subscription. UI bridge subscription is not that event. |
| MT5 server symbol creation | Unavailable: `SymbolUpdate` exists locally, but creation semantics, account entitlements, margin/session configuration and safe templates are unverified. |
| Dual-LP execution | Existing C# engine retains exact ounce sizing, coordinated batch intents, fill/partial/late-fill recovery and SQLite write-ahead journaling. Its live Hub adapter is blocked pending wire-side, order takeover, execution report and reconciliation verification. |
| Production certification | Not complete. Do not represent this installation as a certified live dealing bridge. |

A Python/native Manager bridge does not provide a hard real-time or atomic two-venue guarantee. The DLL's multi-order request queues separate packets, not an atomic cross-LP transaction. Existing unresolved execution questions remain in `../bridge/docs/OPEN_QUESTIONS.md`.

## Run and configure

```powershell
python -m pip install -r router/requirements.txt
npm.cmd ci --prefix router/web
npm.cmd run build --prefix router/web
powershell.exe -NoProfile -ExecutionPolicy Bypass -File router/build_bridge.ps1
python -m uvicorn router.api:app --host 127.0.0.1 --port 8091 --no-access-log
```

Use the existing Windows Python installation with MT5Manager. The running `HybridRoutingService` watchdog already owns port 8091; do not launch a second backend there. It restarts a failed backend and starts at Windows sign-in, under the same user that owns the DPAPI credentials. It does not provide boot-before-sign-in service availability. `python router/service.py stop` requests a clean watchdog stop.

1. **Connections:** configure MT5 Manager and FxCubic Hub API endpoint/credentials. The web UI port does not determine the Hub API port. Saved passwords remain blank in forms and are retained when omitted. Hub accounts need the appropriate APIUser rights; MT5 tick writes need separately verified permissions. An operator's Hub pause survives restarts.
2. **Symbols:** Add symbol, select an existing MT5 symbol, then select the BID and ASK provider and provider symbol from the Bridge API dropdowns. Symbols are scoped to the chosen provider; changing a provider clears its old symbol selection. Save starts the live feed automatically when its switch is On. Each side can independently use the source bid or ask. One Live feed switch controls both subscription and MT5 tick output; Off stops both. No separate publication checkbox or subscription button is required.
3. Saving with Live feed On writes real ticks once the Hub is connected and timestamp/freshness/cross checks pass. The native Manager must have tick permissions. Verify server quote ownership and routing before operation; feed control does not establish two-leg execution or block MT5 client orders. Initial browser tests use isolated fake writers. After the operator enabled the configured feed and requested a fix, real XAUFUT quote writes and independent server readback were verified. No live orders were sent. The compact status/tooltip shows waiting or blocked conditions.
4. **Safety:** retain read/trade controls, emergency stop, account policies, XAUFUT contract/side settings and execution risk limits. Trade mode continues to refuse enablement until the live executor is verified. These execution policies do not themselves install a transport. Read mode/stop blocks new trade admission; it does not disable explicitly configured quote publishing.

Unsubscribing/removing a definition cancels its bridge source subscriptions and stops new output from it. It does not delete an MT5 symbol, clear an already-published last quote, cancel venue orders or remove a client position. Server-side stale-feed handling must be certified before publishing. Existing MT5 clients' subscription events cannot yet start subscriptions automatically; saving the selected target with Live feed On starts the bridge subscription without relying on those events.

## Runtime design

```mermaid
flowchart LR
  Hub[FxCubic SDK callbacks] --> Queue[Bounded C# output queue]
  Queue --> Cache[Latest source quote cache]
  Cache --> Worker[Dedicated MT5 owner thread]
  Worker -->|Opt-in guarded TickAdd| MT5[Existing MT5 symbol]
  Cache --> UI[Immediate latest-value WebSocket deltas]
  Status[Small status heartbeat: 1 Hz] --> UI
  Policy[Durable settings and audit] -.-> Pending[Verified live adapter required]
  Pending -.-> Core[C# dual-leg engine]
```

- Quote callbacks perform no SQL, account scans or UI work. Connections and Safety UI code is loaded on first use. Execution policy payloads are sent only when their revision changes. Browser notification callbacks are coalesced; slow WebSockets time out. Only changed quote rows are sent between status heartbeats.
- Memory is bounded by 100 definitions, their deduplicated source keys, the 4096-item SDK output queue, 16 on-demand directory jobs and a 64-entry directory search cache. Latest values replace old values; historical ticks are not queued or written to SQLite.
- One worker owns native Manager calls. It pumps symbol metadata only, requests a heartbeat every five seconds, and reads directories only when a user searches. When output is off, source ticks do not wake the MT5 worker.
- Output rechecks freshness after potentially slow symbol metadata lookup. Unknown clocks, stale, disconnected, invalid, crossed/locked or rounded-crossed quotes are blocked. Identical source snapshots do not refresh age. Only explicit UTC ISO or standard JS `/Date(unix_ms)/` times qualify; the PDF's tick-looking timestamp is not guessed.
- TickAdd must return explicit `True`. Missing target symbols, failed writes and uncertain outcomes latch output off for that symbol until MT5 reconnect. A successful acknowledgment is displayed as accepted, never as confirmed MT5 client delivery. No order is inferred from a tick.
- Reconnect uses backoff. Incoming prices cannot shorten MT5 reconnect backoff. DPAPI credentials are cached in process memory by settings-file version and invalidated on save, rather than decrypted on every watchdog iteration.
- Operational SQL audit is retained and read on demand at `/api/audit`; it is not broadcast on every tick. The UI status path does not scan client-position, routing-rule or hedge-ledger tables.

No live latency SLA has been measured. A local 50,000-event cache-only run observed about 149k updates/sec, 4.9 microseconds median and 19.8 microseconds p99 ingestion. This excludes SDK receive, OS scheduling, JSON transport, network, MT5 calls, browser rendering and all execution. Reproduce with `python -m router.tools.bench_quotes`; do not interpret it as tick-to-client or order latency.

## Persistence and access

Synthetic definitions use an atomic replacement in the existing ignored `config/router-connections.json`, with optimistic revisions and configuration audit. This file also retains Windows-DPAPI-protected passwords. Settings saves preserve other sections. Quote data remains in memory and is invalidated when definitions/session subscriptions change.

Operator execution policies and audit records remain in `data/router-live.db`. Account/risk saves and synthetic mapping changes engage read mode/emergency stop. Conflicting revisions are rejected rather than overwriting another editor. Draft settings exports exclude credentials. Credentials and account data must not be printed or placed in process arguments.

Direct loopback visits receive an HttpOnly/SameSite local session cookie; remote access still requires viewer/operator keys and cross-origin writes are refused. `ROUTER_LOCAL_AUTO_CONNECT=0` disables automatic local access. Connection/auth changes and all settings remain operator-only. History is preserved; no database was deleted to simplify the UI.

## Verify

```powershell
python -m unittest discover -s router/tests
python -m router.tests.synthetic_ui_acceptance
python -m router.tests.operator_ui_acceptance
dotnet test bridge/Bridge.Tests/Bridge.Tests.csproj -c Release
npm.cmd run build --prefix router/web
```

67 router API/pricing tests and 24 C# execution tests passed, together with both isolated browser flows. The browser checks run isolated backends with no broker credentials. Native publishing tests use fake API objects, and a local `MTTick` object was constructed to verify installed field names without calling a server. No server symbol provisioning or live order was performed. Real tick output was subsequently verified for the operator-configured XAUFUT feed. Prior UI source/reference files are archived under `legacy/router-ui`.

Bridge provider/symbol selection uses read-only `GetConfig("providers")` and `GetConfig("symbols")`. Only provider/symbol identity fields cross the SDK process boundary; connection passwords, tokens and other configuration are stripped before output. The resulting directory is cached for 60 seconds, invalidated on reconnect, and searched through authenticated `/api/bridge/options` endpoints. New or enabled source mappings are checked against that directory before saving. Actual Hub verification returned 12 providers and 35 symbols for the first provider; no live mappings were changed during that check.

## Compact controls and verified price path

Connections use one short row per service; the Bridge endpoint is `host:port`. MT5 connectivity is green, Hub connectivity blue and disconnected/stale states red. Safety defaults to an emergency-stop switch and three quick limits; account/contract/advanced risk settings remain under an expander. The price table displays each LP's bid, ask and spread plus the independently selected synthetic bid, ask and spread.

The live Hub sends provider-price updates without an action field. The SDK decoder now accepts that observed shape, still rejecting explicit delete/non-update actions. The SDK turns .NET tick dates into `DateTimeKind.Local`; those calendar values are converted using the negotiated Hub ServerTimeZone, not the workstation timezone. Hub `GetServerTime` replies calibrate clock skew with measured round-trip uncertainty. RTT above two seconds or offset above five minutes is rejected; calibration refreshes every 30 seconds and expires after 90 seconds. Source tick freshness limits remain enforced.

The installed MT5 `TimeServerRequest` returns broker-clock milliseconds. Output timestamps follow that clock using monotonic elapsed time, rather than assuming workstation UTC equals broker time. Clock samples expire after 15 seconds and are refreshed by the five-second heartbeat. `/api/mt5/tick?symbol=<configured-symbol>` performs bounded selected-symbol server readback; a zero/empty tick is not reported as available. Server quotes were also checked through an independent Manager connection. This verifies server price availability, not terminal group permissions or live execution ownership.

`powershell -File router/tests/check_sdk_prices.ps1` exercises the actual compiled decoder and Hub timezone conversion offline. Unit tests cover measured clock skew, rejected/expired samples, real-time guards, exact spread calculation and broker-clock output timestamps.

Quote WebSockets no longer impose a 50 ms batching delay. Expiration transitions are checked every 100 ms even without incoming ticks; expired effective prices and spreads clear, while source observations remain available for diagnostics. MT5 publishing remains independent of browser traffic and rejects expired quotes. Microsecond cache processing is not end-to-end LP or MT5 latency.

Logs tab: authenticated `/api/logs` returns projected audit events plus up to 500 in-memory connection/feed/publishing transitions. Fetching is lazy and only active while the Logs tab is open (2 seconds; live/pause, search and Refresh). Transition monitoring samples once per second off the price receive path, records no ticks, and never exposes raw audit/configuration payloads. Runtime transition history resets on backend restart; audit history remains durable. The native synthetic execution alternative is documented in `bridge/docs/NATIVE_SYNTHETIC_EXECUTION.md`; no live routing was enabled.
