# FxCubic native TOB feeder

Built executable: `bin/FxCubicTOBFeeder.exe` (Windows x64, .NET Framework).

This is a quote-only Gateway API integration, compiled against the locally installed MetaTrader SDK. It is a staging build, not a verified replacement for the current live feed. No Centroid code or binary is used. Binary inspection found QuickFIX components in the supplied Centroid DOM feeder and gateway; their provider protocols cannot be inferred from their filenames or reused as an FxCubic adapter.

## Behavior

The existing FxCubic SDK connector owns source subscriptions and synthetic composition. The feeder retrieves the latest eligible quotes from the local backend every 50 ms and sends changed observations with Gateway API `SendTick`. This is a latest-value feed and can skip intermediate observations; it has no measured end-to-end latency SLA. It exports no accounts, passwords or orders.

Crossed, locked, expired, unverified and disabled quotes are excluded. Remaining source freshness travels with each quote; the feeder subtracts the entire HTTP request/parse duration before sending. Failed sends are retried through a fresh snapshot, never a disk backlog. Sending acceptance does not establish terminal delivery. Logs record source connection transitions, not every tick.

`ROUTER_TICK_TRANSPORT` selects exactly one local publisher at backend startup:

* `manager` (default): existing Manager `TickAdd`; the feeder endpoint refuses export.
* `native`: Manager `TickAdd` is bypassed, and the feeder can retrieve quotes. The Manager connection still provides existing-symbol validation and broker clock synchronization, so its own diagnostic files may continue. Switching does not remove SDK logging.

The backend's publishing status deliberately reports native delivery as unverified. Only one feeder process must be registered for the symbol mapping; use MT5's feeder lifecycle to supervise it.

## Build and offline check

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File native/build.ps1
.\native\bin\FxCubicTOBFeeder.exe --self-test
```

The self-test verifies quote guards and assembly resolution without connecting to an MT5 server. Python tests additionally verify transport exclusivity, authentication, quote projection, freshness, rounding guards and log retention.

## Staging activation

Use a staging MT5 installation and existing symbols first. Stop the existing watchdog before starting another backend. Preserve the same Windows user for DPAPI-protected connection settings.

```powershell
python -m router.service stop
# Wait for the current watchdog and backend to exit before the next command.
$env:ROUTER_TICK_TRANSPORT='native'
python -m router.service
```

The watchdog creates `data/native-feeder.token` and passes its value only in the backend environment. The feeder reads `FXC_FEEDER_TOKEN_FILE` when set, otherwise `native-feeder.token` beside the executable when present, otherwise the project's `../../data/native-feeder.token`. Do not put the token in command-line arguments. The HTTP source is fixed to loopback port 8091; another host requires an explicitly implemented authenticated transport. If the feeder is copied to a remote History server, this build requires the router backend on that same server.

## Module discovery fix

The original staging build attempted to load the quote token before SDK initialization, so MT5's `/description` discovery command exited without producing metadata. The corrected executable lets the SDK handle `/description` first, accepts its `MT_RET_OK_NONE` result as success, and loads credentials only after receiving a live feeder configuration. It also supplies the module identifier `FxCubicTOB`.

The build now tests `/description` in a fresh deployment folder with a deliberately missing token and verifies the generated `FxCubicTOBFeeder.exe.description` contains the feeder name, module ID and quote-only mode. Use `FxCubicTOBFeeder-deployment.zip` and its `INSTALL.txt` for replacement on the remote server. Discovery is verified locally; appearance in the remote Administrator list remains to be confirmed there.

Register/configure `FxCubicTOBFeeder.exe` as an MT5 data feed using the licensed SDK/Administrator setup for your installation, preserving required DLLs beside the executable. Gateway factory initialization, MT5 process registration, native server handshake and terminal delivery have not been tested here. The feeder waits for MT5's feeder configuration callback before requesting quotes. Independently verify received server and terminal prices, disconnect behavior, symbol mapping and stale-feed handling before switching a live installation.

To revert, stop the native feeder and watchdog, remove `ROUTER_TICK_TRANSPORT` from the launcher environment, and restart the existing watchdog. Native activation was not performed as part of this build.

## DOM and trade gateway

No DOM executable is supplied: the current source integration contains bid/ask observations, not verified multi-level prices and quantities. Creating invented depth would be incorrect.

No live trading gateway is supplied. A quote feeder does not implement client-order takeover, parent/child execution confirmation or reconciliation. Those integration gaps remain documented in `../bridge/docs/OPEN_QUESTIONS.md`. A full gateway needs verified FxCubic execution semantics and staging tests for rejects, partial fills, late fills, disconnect and recovery.

## Logs and cleanup

The watchdog retains seven calendar days of SDK `YYYYMMDD.log` diagnostics, pruning at startup and hourly. Its own service log already rotates at 5 MiB with three backups. Audit database/history/configuration and MT5 caches are excluded from pruning. The initial cleanup archives older daily logs and the retired `legacy` tree outside the application; see `../CLEANUP.md`.
