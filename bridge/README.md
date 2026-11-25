# XAUFUT dual-LP bridge

The real-data web UI is at http://127.0.0.1:8091, served by the existing router application. See [live UI setup](../router/README.md). The C# console host described below is separate from that UI and supports paper/dry-run testing only.

Built for .NET Framework 4.8. **Paper/dry-run implementation; live Hub execution is intentionally unavailable.** This is not ready to route client money. No live connection, order, or configuration change was run during development. The old markup application was moved to `../legacy/fxc-markup`; the existing reporting app and router remain separate. The SDK now lives at `../vendor/fxcapi/FXCAPI.dll`.

## Build and verify

From this directory:

```powershell
dotnet build XauFutBridge.sln -c Release
dotnet test XauFutBridge.sln -c Release
.\Bridge.Service\bin\Release\net48\Bridge.Service.exe --console --paper --input examples/orders.json --once
```

Requires the .NET SDK to build and Windows with .NET Framework 4.8 to run. `Microsoft.NETFramework.ReferenceAssemblies` supports compilation in Linux CI. SQLite runtime tests currently require Windows because the selected System.Data.SQLite package provides Windows native interop. `dotnet build` builds all five projects; `dotnet test` alone may only build test dependencies.

Default mode is `--dry-run`: no Hub connection or execution is created. Dry-run logs intended leg sends to SQLite/JSON and simulates silence, rather than inventing fills. `--paper` supplies synthetic quotes and simulated fills. `--once` exits after the supplied inputs reach terminal states, or fails on a deadline. Both modes use artificial quotes, clearly labelled in health responses. Always use a dedicated database per mode/scenario. A host with previously journaled unresolved paper legs conservatively blocks admission until reconciled. Input files contain an array of `ParentOrder` objects; see `examples/orders.json`. Identical IDs are never resubmitted.

`--live` requires `live: true` **and then still fails** with the verification blocker. There is no configuration override for the live blocker. `Bridge.Hub/FxcHubClient.cs` implements a read-only connection and subscriptions for engineering inspection and the configuration tool; it is not wired into the execution host. It deliberately refuses all operational writes and order sends. The separate configuration tool has an explicit write path.

## Layout and behavior

- `Bridge.Core`: no FxCubic dependency. Quote composition, guard/recovery hold, sizing, cumulative fill processing, SQLite WAL journal (`synchronous=FULL`), admission/rate/account/exposure/hours/roll guards and simulated LP.
- `Bridge.Hub`: the sole direct FXCAPI reference. Verified connector callbacks, bounded receive queue, reconnect with backoff/jitter, resubscriptions, request UID matching. Both unverified order trigger strategies fail closed.
- `Bridge.Service`: console or ServiceBase host, Serilog JSON rolling files, `/health`, `/metrics`, file kill switch, explicit dry-run/paper inputs.
- `Bridge.Tests`: xUnit tests with real temporary SQLite journals and configurable fake LP behavior.
- `HubConfigApplier`: read/diff XAUFUT config; defaults to dry-run; backup + `--apply` required for SetConfig.

Execution maps client BUY to spot BUY / futures SELL, and SELL to spot SELL / futures BUY. Mapping is configurable. Both legs must be opposing sides and carry exactly equal ounces with no rounding. Composed fill is `futures average - spot average`, recorded as a basis value, **not** reported to MT5 as an executable instrument price. When terminal partials differ, retain the matched ounces and flatten only excess on the same LP. `Unwound` can therefore retain a matched basis position; inspect `MatchedOunces`, not only the state label. Completing a partial remainder is not supported.

Unknown original or unwind outcomes latch admission off. A timeout does not establish a cancellation. Recovery orders retry only after definitive terminal rejection/partial completion. An uncertain unwind goes to `UnwindFailed` for manual reconciliation; it is never blindly retried. Late original fills reopen recovery even after `BothFailed` or `Unwound`. `UnwindFailed` remains a manual incident and does not automatically trade again. Every child intent is committed before send, and callbacks are applied as cumulative fills. Reconciliation never resends original children.

Open exposure limits are conservative gross matched ounces, including completed basis positions. There is no position-close netting in this implementation. SELL is a reverse basis trade, not an inferred close of a prior parent.

## Configuration and operations

`appsettings.json` includes LP names, contract sizes and steps, mappings, slippage/deviation limits, guards, account/global limits, UTC hours, roll window, paths, and health listener. Defaults are examples, not verified LP instrument specifications. Exact quantities and actual contracts must be supplied before live certification. Configuration is validated before startup.

The default listener is `http://127.0.0.1:8092/`. `/health` returns 503 when admission is blocked; `/metrics` exposes admission, guard, unwind and queue counters. Requested production latency/skew/slippage metrics remain tracked in `docs/OPEN_QUESTIONS.md`; the current counters must not be mistaken for complete production observability.

Create the configured `killFile` to block new admissions. In-flight parents still process fills/recovery. Remove the file to allow recovery after the clean hold if no incident is latched. Reconnect requires explicit operator re-arming at the engine variable input; reconnect never overrides a remote kill. The paper host arms only its simulated input on startup. Real `SubscribeVariable` event decoding is blocked pending verification.

No credentials are included. Hub configuration inspection uses only environment variables named by `usernameEnvironment` and `passwordEnvironment`. Use an APIUser-rights account. Do not print secrets or put them on command lines. No DPAPI file support is implemented; environment credentials are the supported alternative.

## Windows service

Build Release, copy the entire output directory (including x86/x64 SQLite interop folders) to a stable installation directory, and give a dedicated account access to the journal/log directory. Use **absolute paths** in a service configuration; SCM's working directory is not the project directory.

Example registration from an elevated PowerShell, after reviewing installation paths:

```powershell
New-Service -Name XauFutBridge -BinaryPathName '"D:\Services\XauFutBridge\Bridge.Service.exe" --config "D:\Services\XauFutBridge\appsettings.json" --paper' -StartupType Manual
# Configure its dedicated service account in services.msc before starting.
# Reserve the configured loopback HttpListener URL for that account if needed.
Start-Service XauFutBridge
Stop-Service XauFutBridge
```

Service registration/start was not performed. Shutdown records outstanding parents; a production supervisor must alert on an incomplete shutdown. Automatic roll execution, client fill reporting, live trigger ownership, authoritative replay, real LP connection health, and full operational metrics are outstanding. See [OPEN_QUESTIONS](docs/OPEN_QUESTIONS.md), [Hub setup](docs/HUB_CONFIG_XAUFUT.md), and [runbook](docs/RUNBOOK.md).

## Verification scope

The tests exercise quote sourcing, crossed/stale/basis guards with hold, BUY/SELL mapping, fills/composed basis, rejects/unwinds, late fills, partials, durable idempotency/restart replay, reconnect/re-arming, both engine kill inputs, sizing mismatch, write-before-send, unwind retries and timeout safety. The load test submits two 50-parent batches on a simulated clock. It checks state integrity, **not** a sustained production throughput or latency guarantee. No test claims to certify the Hub's wire semantics or MT5 completion.

## Dual-LP implementation update

The execution core now indexes child-to-parent correlation, counts terminal outcomes once for rejection monitoring, ignores duplicate terminal reports and latches conflicting terminal reports for authoritative reconciliation. Tests cover unequal LP contract sizes (100 one-ounce contracts against one 100-ounce contract), exact partial exposure matching and excess-only recovery. There are 27 passing execution tests. The separate paper/dry-run service exposes `/executions` for parent/child state and additional execution-report counters at `/metrics`. These endpoints do not imply live execution capability.

The requested execution path is exclusively FxCubic dual-LP execution for XAUFUT. Ordinary MT5 broker execution is not an alternative fallback. The active real-price router remains independent of this offline execution host. Its configured subscription continues publishing synthetic prices to MT5.

Live integration requires the matching SDK order sample or staging protocol traces establishing: exclusive parent handoff (ordinary Hub route suppression), parent/client completion and rejection, child order side and quantity units, cumulative fill and correction identity, cancellation acknowledgement, and authoritative replay completion. The supplied DLL and PDF do not establish these semantics. No live order transport or trading switch has been enabled by this core update.

The official SDK package has now been inspected: [verified methods and remaining integration requirements](docs/OFFICIAL_SDK_REVIEW.md). `FxcOrderProtocol` provides tested offline pair payload and replay request construction. Thirty-one execution/protocol tests pass; the live execution adapter remains disabled.
