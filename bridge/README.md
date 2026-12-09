# XAUFUT dual-LP bridge

## Equal-lot replicated execution (offline)

Select `executionMode: ReplicatedLots` with `examples/replication.json` to run the new `ReplicatedExecutionEngine`. The existing equal-exposure engine remains available for legacy simulations. This does not enable the live Python dashboard's Bridge execution switch, change Hub configuration, create an MT5 symbol or connect a client-order trigger.

| Parent event | Spot LP1 | Futures LP2 |
|---|---|---|
| Buy 0.01 lots | Buy 0.01 lots | Sell 0.01 lots |
| Sell 0.01 lots | Sell 0.01 lots | Buy 0.01 lots |
| Close an original parent | Close its remaining mapped LP position | Close its remaining mapped LP position |

This is volume replication, not allocation. Each leg carries the full client lot amount. Protocol quantities are calculated independently as `lots * ouncesPerLot / ouncesPerContract`. LP minimum/maximum lots, lot steps and contract quantity increments must all match exactly. There is no rounding fallback. The sample future permits fractional contracts for simulation; a real whole-contract future will reject 0.01 lots unless its actual contract specification supports that size. Unequal ounces per lot are rejected unless `allowUnequalLotExposure` is explicitly enabled, and their physical residual remains visible in exposure metrics.

The replicated synthetic price is a signed spot-minus-futures instrument:

```text
a = spot.ouncesPerLot / lotOunces * pricing.spotPriceScale
b = future.ouncesPerLot / lotOunces * pricing.futurePriceScale
bid = floor_to_tick(offset + a * spot.bid - b * future.ask - bidMarkup)
ask = ceil_to_tick (offset + a * spot.ask - b * future.bid + askMarkup)
```

Price scales describe unit normalization, not percentage allocation. Quote validation checks both LPs' Bid/Ask, trading/price connectivity, UTC timestamps, source age, inter-LP skew, basis band and output spread. Older ticks cannot replace newer ones. The configured offset keeps the displayed instrument positive; it is not an outright gold price or additional trading profit. Real MT5 tick value, margin, financing and settlement rules must be verified before publishing this product. The CLI uses artificial quotes exclusively.

### Dashboard option

In **Symbols**, click **Execution** beside a configured symbol. Select the Spot LP, direction, lots and fault scenario, then **Simulate open**. **Test close by ID** uses the selected pair ID in a fresh, isolated replay and shows each original close target and remaining exposure. These are simulations with artificial quotes and example contract specifications, never live positions. Editing normal feed settings does not enable replicated execution.

The panel retains unresolved request IDs and checks the same payload after response loss. Stable terminal states do not append repeated unchanged journal transitions or alerts. Cumulative fill updates remain durably recorded.

The authenticated `/api/synthetics/replication/validate` endpoint invokes the C# simulator in a worker thread with a fixed executable, a 30-second timeout, unique request IDs and isolated journals under `data/replication-previews/`. The same request ID and payload returns the cached result; changed content or an unresolved run is refused. This endpoint does not send live orders, write Hub settings or substitute MT5 dealer routing.

### Build and validate without sending live orders

From `bridge/`:

```powershell
dotnet build XauFutBridge.sln -c Release
dotnet test XauFutBridge.sln -c Release
.\Bridge.Service\bin\Release\net48\Bridge.Service.exe --config examples/replication.json --dry-run --input examples/replication-open.json --once --journal runtime/dry-replication.db --report runtime/dry-replication.json
.\Bridge.Service\bin\Release\net48\Bridge.Service.exe --config examples/replication.json --paper --input examples/replication-roundtrip.json --once --journal runtime/paper-replication.db --report runtime/paper-replication.json
```

Use a new journal for each independent scenario. Identical IDs are idempotent; reusing an ID with different content fails. Routing, contract, mapping and pricing fingerprints are persisted; changing them for a populated journal requires explicit migration. Log paths and runtime risk limits can change without rewriting historical position identity. Tracking stops at `maxTrackedParents`; no unsafe automatic journal deletion is implemented.

`--dry-run` writes both child intents but supplies no execution reports. Its `sends` count refers to simulated transport calls, not LP orders. Unknown children remain unknown; no client fill is invented. `--paper` supplies simulated execution reports to exercise fills and linked closes. Reports always include `live_supported: false` and `client_confirmed: false`.

Available fault scenarios are `reject-lp2`, `partial-lp2`, `timeout-lp2` and `reject-close-lp2`. Use `replication-partial.json` (0.02 lots) to demonstrate a valid 0.01-lot partial fill. A paper timeout exits with code 2 while a child remains unresolved, even if known exposure was compensated. This is an expected safety outcome, not successful full execution.

### Closing, recovery and monitoring

Each parent request gets a GUID `Id` by default when omitted; supplied stable client IDs remain supported. Preserve the same request ID on network retries (do not construct a new request for a retry). LP child/position IDs are derived from the parent ID and persisted; recovery orders have their own IDs and retain `CloseOfChildId` pointing to the original position. A close request has a separate unique ID and `CloseOf` identifies the original pair, never a row number or the latest trade. The exposure endpoint includes `position_id`, `account`, unknown-outcome flags and `close_requests` with request ID, original pair ID, status, reason and remaining contracts per leg. Unknown outcomes are not confirmed remaining balances and must be reconciled.

A failed close retains and reports remaining exposure. Dispatch validates that each reduction targets the same account, LP and symbol and opposes its original position. It never reopens a successfully closed leg to simulate an undo.

A close must provide `CloseOf`, the original client account, the opposite parent side and a valid remaining quantity. Children target the original LP child identities. Concurrent closes reserve their pending quantities and cannot over-close. Close retries keep the closing direction; they never reopen the already-closed counterpart.

Incomplete opens flatten attributable fills on both LPs; partial parent fills are not confirmed to MT5. Definitive terminal close rejections/partials can retry only the remaining close volume within `unwindRetries`. Unknown sends or close results are never blindly retried. Late fills remain monitored, duplicate cumulative reports are ignored, and conflicting reports latch admission for reconciliation. Recovery can close a healthy LP when the other LP's feed is down; it still needs a fresh, valid quote for the LP being closed. Exposure remains visible after failed recovery. No small-loss or atomic-execution guarantee is made.

The core journals every original/recovery intent before dispatch and does not hold its state gate while awaiting transport calls. JSON audit logs carry parent/child identities and transitions. In a non-`--once` offline run, port 8093 exposes `/health`, `/metrics`, `/executions` and `/positions`, including raw child state, lots, contract quantities, outstanding exposure, alerts and unresolved-child counts.

### Live boundary remains closed

`live: true`, `--live`, a non-simulated transport, and attempts to encode position-targeted closes through the unverified FxCubic payload path remain blocked. `FxcOrderProtocol.BuildReplicatedPair` only constructs offline opening payloads using the documented wire side encoding and contract quantities. No normal MT5 dealer execution is substituted for LP routing.

Live activation still requires exclusive client-order ownership, ordinary-route suppression, verified parent completion/rejection and partial-close semantics, provider execution/cancellation/replay contracts, position-targeted closing and installed Hub synthetic configuration. Neither order observation nor a Boolean rule callback establishes those contracts. No live API restriction has been bypassed.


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

## Legacy equal-exposure mode: layout and behavior

The behavior below describes `EqualExposure` only. For equal-lot replication and linked closing, use the `ReplicatedLots` section above.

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
