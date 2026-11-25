# Native FxCubic synthetic execution route

Official capability evidence: https://fxcubic.com/technology/ (Synthetic Instruments), reviewed 2026-11-20. FxCubic describes GUI-created synthetic instruments, A-book execution with leg confirmations before client confirmation, and residual accumulation/hedging. This establishes a product capability, not the configuration schema or entitlement of this installation.

## Why use this route

The installed SDK decompile at `bridge/evidence/sdk/FxCubicApi/ApiConnector.cs`, around lines 902-930, decodes OrderData, invokes OnOrderCheck(ref order), then replaces response data with `{result: flag}`. It does not re-encode the modified order or response. API v1.4 section 5.1 confirms Boolean rule matching. This cannot be treated as a paired client-completion API. Observing BaseOrders and creating two new orders would not establish suppression of the original route.

Native synthetic A-book execution is therefore a documented alternative to a custom takeover adapter. In this arrangement FxCubic owns client lifecycle and LP execution; the local application manages mappings, limits, pricing and monitoring after a verified integration is available. Never run a local child-order sender alongside native synthetic execution for the same parent.

## Required installation evidence

- Export XAUFUT native synthetic leg definitions, A-book handler, platform symbol/account-group mapping and provider routes from this Hub's administrative GUI. Use its actual schema; do not invent SetConfig keys.
- Confirm this installed version/license supports the documented synthetic execution capability and both selected providers.
- Preserve requested mappings: BID Scope_Prime/XAUUSD and ASK TraderHub/GOLDDEC6.AG. Pricing-side selection does not itself define a synthetic execution instrument. Verify independently that the native synthetic quote formula supports the requested absolute Bid/Ask composition rather than assuming a futures-minus-spot formula is equivalent.
- Verify BUY/SELL leg sides, actual contract sizes and quantity steps, parent close behavior and futures expiry. A 0.01-lot parent at 100 ounces/lot represents one ounce. A provider's minimum quantity can make that unexecutable as an immediate leg. Do not round silently or replace two-leg execution with accumulated residuals without the operator explicitly choosing that behavior.
- Retain the saved 0.01-lot per-order maximum. Configure the authoritative Hub/MT5 admission limit as well; the local saved policy alone does not enforce orders handled independently by the native Hub.
- In staging, confirm the two LP children correlate to exactly one MT5 parent and client confirmation follows the intended leg outcomes. Test partial/reject, late fill, disconnect, restart, close and unknown outcomes. Verify actual compensation and residual behavior rather than inferring it from the product page.
- Confirm the source of truth for quotes. Current Manager TickAdd output remains active; native Hub pricing must not independently compete with it after native execution configuration is adopted. Do not change feed ownership until the new path is verified.

## Inspection and current state

`bridge/tools/InspectHub.cs` is an explicit read-only schema inspector. It reads credentials through stdin, calls documented GetConfig(null), and emits property names/types plus top-level section names; raw scalar configuration values are not emitted. A bounded inspection attempt timed out, so no live native-synthetic schema has been established. It did not send orders or SetConfig. The inspector is not part of the running bridge.

The minimal Logs tab displays durable projected audit events and a bounded in-memory connection/feed/publish transition history. It logs no ticks and never returns raw audit payloads or SDK credentials. Native execution is not enabled by the Logs update.
