# Live MT5 dual-account trading

The **Dual Trade** tab submits direct MT5 Manager dealer requests to two different logins on the MT5 server configured in **Connections**. It uses the existing Manager credentials with two dedicated persistent Manager sessions. Trading-account terminal passwords are unnecessary when the Manager has the necessary account access and dealer permission.

## Use

1. Configure the MT5 Manager server, login and password in Connections.
2. In Dual Trade enter two different MT5 logins, symbols, directions, lots and deviation points.
3. Save settings.
4. Turn the header **Trade mode** switch on. Both accounts and quotes are checked before enabling; this explicit action releases an active emergency stop only after successful checks.
5. Select **Place both trades** to send real orders concurrently.

Enabling is tied to the saved preset revision and does not survive a backend restart, a trading connection failure, an emergency stop, selecting Read mode, or changes to the MT5 connection. Saving another preset also disables manual trading. The visible Trade mode switch controls this manual account route. Synthetic LP execution remains unavailable and does not gate account trading.

The production endpoint has no paper execution mode. The isolated test fixture uses fake adapters; it is never imported by the production service.

The **Bridge execution** toggle selects the saved execution route. Off selects Normal direct Manager dealer execution; On selects Bridge LP execution. Changing or saving the route requires re-enabling Trade mode. Bridge execution is currently unavailable because the connected Bridge does not expose a verified order/report/reconciliation interface. Selecting Bridge refuses all new manual orders, including direct WebSocket submissions; it never falls back to Normal. This is a route selector, not a paper/live selector. Normal execution has not yet produced a verified broker fill; the observed Invalid request (10013) must be resolved before calling this route production verified.

The callback decoder handles both native MTConfirm and MTRequest result schemas, ignores queue progress and treats a rejected MTConfirm's echoed requested volume as zero filled volume only when no deal is reported. Missing history remains unknown, including a confirmed empty history result; an empty list alone cannot clear a reconciliation latch.

## Transport and constraints

`router/mt5_trading.py` owns one worker thread and ManagerAPI object per leg. Each order session pumps symbols and group metadata so account-adjusted Bid/Ask is available, and stays connected between submissions. It does not pump all users or positions. No dealer queue is started or locked. Normal mode uses `TA_DEALER_POS_EXECUTE` (200), with the market flag for Market execution symbols and no `TA_FLAG_SKIP_MARGIN_CHECK`. Client `TA_MARKET`/`TA_INSTANT` actions previously returned Invalid request (10013) through this DealerSend route. This is explicit dealer execution; it does not establish ordinary client or LP/Bridge routing.

Both preflights must pass before submission: numeric and different logins, account rights, group-specific symbol availability, direction, exact volume units/minimum/maximum/step, FOK/IOC support and a fresh uncrossed quote. Metadata is cached for up to five seconds; account/group changes are still enforced by the MT5 server. Both prepared requests are rechecked before committing their journal intent.

The route supports Instant and Market execution symbols that allow FOK or IOC. Request and Exchange execution are refused. Deviation is sent in points; the broker's execution mode determines how it is enforced. It is not a guaranteed slippage cap for Market execution. Margin-check bypass is not requested. The server enforces the configured Manager execution permissions and behavior; this route must not be represented as proof of client or LP routing. Netting/hedging still affects position results. An opposite order on a netting account may reduce an existing position.

Each request has a durable ID and a deterministic 27-character broker comment. Returning from DealerSend does not establish a fill. Final DealerResult callbacks are decoded into filled, partial, rejected or unknown results, including tickets, filled volume, price and return code. Callback timeout and connection errors remain unknown and are never retried automatically.

## Persistence and recovery

The live journal is `data/manual-pairs-live.db` (override with `ROUTER_MANUAL_LIVE_DATABASE`). Full settings and server identity are committed before either send. Each leg's report is persisted as it arrives. Duplicate request IDs return the saved result; changed settings with the same ID are refused.

A browser disconnect does not cancel a submitted task. Pending requests and ticket reservations survive refresh in the server journal and are rediscovered independently by the browser. A process crash leaves durable unknown intents. Unknown and partial close results reserve only affected tickets; unrelated requests remain available.

Use **Check result** and **Reconcile from MT5** to read broker order/deal history from the original server. Reconciliation matches the durable broker comment, login, symbol, direction and order-linked deal volume. Missing records remain unknown. A known mixed or partial pair requires explicit **Acknowledge unmatched exposure and allow new pairs** after reviewing/managing its exposure. Acknowledgement does not close or offset any position. There is no override for an unknown result and no automatic compensating order.

## API

- `GET /api/manual-trade`: preset, connection status, readiness and outstanding request ID.
- `POST /api/manual-trade`: save a revision-checked preset.
- `POST /api/manual-trade/enable`: revision plus enabled Boolean.
- `/ws/dual-trade`: authenticate with the existing operator token or local session cookie, wait for ready, then send mode `live` and a TradePair. Connections must be `mt5-1` and `mt5-2` respectively.
- `GET /api/manual-trade/live/{request_id}`: durable result lookup.
- `POST /api/manual-trade/live/{request_id}/reconcile`: read-only broker reconciliation; optional `acknowledge_exposure` Boolean.

Mutations and results require operator access. Cross-origin commands are refused. Credentials remain server-side.

## Timing and verification limits

Each session is persistent and dispatch is concurrent, but the two orders are not an atomic transaction. Reported send skew measures the two local DealerSend invocation times. Preflight time and total backend processing time are also recorded. These exclude browser-to-server transit and cannot guarantee broker fill simultaneity. Network, SDK scheduling, storage and broker execution determine achieved latency.

Build, dispatcher/API/adapter checks and an isolated browser flow verify implementation without real orders. Live fill behavior and latency cannot be certified without observing actual broker executions. No real trade was placed during implementation.

## Hedge P&L monitor

The **Hedge P&L monitor** switch below the account form opens a dedicated WebSocket stream. A separate Manager session samples positions for only the two saved account logins with `PositionRequestByLogins`. It does not scan all client positions and never uses the order-submission sessions. Sampling stops when no browser is watching.

The default sampling target is **100 ms** (`ROUTER_HEDGE_PNL_INTERVAL_MS`, bounded to 50-2000 ms). Reads run serially in one worker with a latest-value cache, so a slow SDK response cannot create an unbounded queue. The screen shows measured read duration, actual interval and estimated sample age. Data older than one second is marked stale. These are snapshot timings, not a guarantee of tick-to-browser latency or broker mark freshness.

Each card covers open positions for that saved account and symbol: floating profit, swap, profit plus swap, position count and buy/sell lots. Combined net is account 1 net plus account 2 net; difference is account 1 net minus account 2 net. These comparisons are unavailable when the account deposit currencies differ. Closed P&L and commissions are excluded. Failed/missing position reads never become zero balances. Positions on other symbols are excluded.

The financial fields are distinct in the [MetaQuotes position-properties reference](https://www.mql5.com/en/docs/constants/tradingconstants/positionproperties). Currency/group metadata is refreshed every five seconds. No local approximation of position P&L or exchange-rate conversion is substituted for the server values.

`GET /api/hedge-pnl` returns the latest cache; `/ws/hedge-pnl` streams it after authenticating with the existing session/token. Viewer and operator access are supported; cross-origin monitoring is refused. The monitor never submits, closes or offsets a trade.

## Account-specific search and prices

Both manual account fields now use the dedicated account directory. Search an exact login or an explicit prefix such as `123*`, then choose a symbol available to that account's group. Full account details are not scanned on timers. Exact account matches avoid a prefix directory scan. Contract size, lot step, volume bounds and tick increment are shown after selection.

The hedge monitor also streams each saved account group's Bid/Ask and source age. Manual preflight uses the ordinary MT5 account Ask for Buy and Bid for Sell. Market execution is still controlled by the broker; these fields cannot force a named LP's quote onto an account or guarantee slippage. Cross-LP quote calculations and routing qualification are documented separately in [Cross-LP Arbitrage](CROSS_LP_ARBITRAGE.md).

The manual route prefers FOK when advertised and selects IOC for IOC-only symbols. Partial or mixed IOC fills remain journaled and reserve affected uncertain tickets until broker reconciliation; no remainder is retried automatically. Live Bid/Ask monitoring opens by default, with separate 60-second charts and visible gaps for stale/unavailable data. Charts retain at most 1,200 observations per symbol, use actual received quotes and respect reduced-motion preferences.

Confirmed native `MT_RET_ERR_NOTFOUND` (13) on a False position/deal-list response is treated as an empty result after account/currency validation. Permission, connection and unknown failures remain unavailable. The quote monitor also pumps group metadata; raw ungrouped quotes are never silently substituted for account-adjusted prices. Charts start with a 10-second view and expand to a bounded 60-second rolling history.

The dashboard uses fixed one-minute chart windows, stable numeric formatting and compact Live/Delayed status. Last-known stale quotes remain visible without breaking the chart or implying a fresh tick; missing values and interruptions longer than three seconds still break the line. P&L freshness does not control quote continuity. Restored unresolved requests display Reconcile previous pair, leave configuration editable when no send is active, and never appear as a permanent Submitting state.

## Closing the pair

**Close both** below the account cards submits one ticket-specific close per account concurrently over the existing sessions. It closes the full selected volume. When an account has multiple positions on its configured symbol, choose its ticket first. Other symbols and accounts are outside the close scope.

The server verifies both tickets, account ownership, symbols, direction and exact remaining volumes before either send, then rechecks both prepared positions. Requests carry Position and TA_FLAG_CLOSE plus the supported filling policy. Changed or absent positions reject the pair before dispatch. Duplicate request IDs replay the saved close result without sending again; unknown and partial outcomes retain ticket-scoped reconciliation reservations. Never retry an uncertain close blindly.

The same journal records operation=open/close and local dispatch skew. Concurrent sends are not atomic broker execution. Live positions were inspected but never closed during implementation verification.

History reconciliation searches both local UTC and the broker server clock interval and still requires exact account, symbol, direction, volume and hashed request comment matching. It records actual order and deal tickets from broker history. An incomplete DONE answer cannot suppress the subsequent ticket-bearing result; a DONE result without tickets triggers a read-only history lookup.

## Multiple pairs and IDs

Set **Pairs** from 1 to 20. Lots remain per order; the preview shows total orders and lots on each account. A batch executes pairs sequentially, with the two legs of each pair dispatched concurrently. Only a fully filled pair permits the next pair. Rejections, partial fills, unknown outcomes, safety changes or preflight failures stop the remaining batch. Separate MT5 positions require hedging accounts; netting accounts may combine the resulting deals into one position.

The batch UUID and every derived pair ID are committed before any send. Each pair has two distinct client trade IDs and hashed MT5 comments. The journal records its order/deal tickets, operation and status. Replaying a batch ID returns its original results; changing its settings is refused. Restarted/interrupted batches never automatically resume unsent pairs. **Trades** lists the latest 30 pairs and opens their detailed results. **Close both** remains ticket-specific and never multiplies closes by the Pairs count.

Timing columns separate SDK call duration (microseconds), callback acknowledgement latency (milliseconds), and full local result processing time. Send gap is reported in microseconds using the actual two SDK invocation timestamps. Callback latency includes network, server and SDK processing; it is not a synchronized broker-fill timestamp or a microsecond execution guarantee. Durability and account/quote checks remain enabled.

**Hedge math** uses 80-digit Decimal arithmetic and MT5 contract metadata returned by the existing preflight, without extra market requests: units=filled lots*contract size; signed units are positive for buy and negative for sell; residual=sum(signed units); quantity ratio=units2/units1. Entry cash basis=-sum(signed units*fill price) is shown only for balanced opposite units with matching base and profit currencies. It is not net profit. Commissions, slippage, financing, closing spreads and changing spot/futures basis still matter. Different bases/currencies are not combined.

P&L difference=account1 net-account2 net measures the imbalance between the two monitored account/symbol totals. Combined P&L=account1 net+account2 net is their open hedge total, including swap, excluding commissions and closed P&L. The monitor compares account/symbol aggregates across all open positions, not an individual pair, and never adds different deposit currencies.

## Live price comparison

Below the price cards, Price comparison uses the two received account quotes. It shows each spread (ask-bid) and mid ((bid+ask)/2), dynamically selects H by the higher mid and L by the lower mid, and applies the requested definitions exactly: Bid gap=H bid-L bid; Ask gap=H ask-L ask; H to L=H bid-L ask; L to H=H ask-L bid; gap difference=abs((L to H)-(H to L)); mid gap=H mid-L mid. Equal mids consistently choose Account 1 as H. Gap difference also equals the sum of the two spreads.

Calculations use exact fixed-point BigInt arithmetic and MT5 price precision, with an extra digit for half-tick midpoints. Signed gaps remain signed. Missing, stale, crossed, nonpositive or nonfinite quotes produce unavailable current values rather than calculations. Existing trading, position closing and PnL calculations are unchanged.

Observed daily minimum H to L and maximum L to H are keyed by both accounts and symbols and retained in browser localStorage across refreshes. The date is Asia/Kolkata (IST), independent of the computer timezone. The date is checked each second so extrema reset at midnight even with no valid quote; the first subsequent valid comparison initializes that day's range. Only quotes observed while this browser monitor is open contribute; these are not server-wide full-session market extremes. Storage restrictions fall back to the current page's in-memory range.

Run `npm.cmd run test:quotes` in router/web (Node 22+ with TypeScript stripping, Node 24 installed here) for exact formula, sign, precision, tie, invalid-quote, spread identity and midnight-boundary checks. Isolated UI acceptance also verifies live H/L flips, negative gaps, observed extrema and unavailable-quote behavior.

## Dispatch validation and display stability

MT5 clock calibration and quote-age calculations use the high-resolution performance counter, with half-round-trip uncertainty plus one millisecond for timestamp rounding. Relative connection health and journal timestamps retain their existing clocks. The synthetic/LP books share one high-resolution clock domain in production.

Both prepared legs validate a fresh account-group cached quote before committing intent, and each owner thread repeats the check immediately before DealerSend. The latest executable side must remain within the configured deviation from the original prepared quote; the request does not gradually reset that anchor. Local rejection before DealerSend is recorded as sent=false with zero filled volume, not a broker rejection or an uncertain send. Actual market fills can still slip after dispatch; Market execution is not a guaranteed exchange-enforced price cap. The adapter does not retry uncertain outcomes.

The LP engine checks its mandatory capability set using literal booleans; an empty or incomplete adapter capability map cannot arm or qualify. After the FULL journal commit it rechecks control generation, freshness, exact quote sequences, risk age/currency/loss and exposure including its own reservation exactly once. Invalidated intents are recorded as terminal local no-send rejections. Actual entry slippage cash (positive for worse fills, negative for improvement) and projected profit headroom are recorded alongside fill-based projected net; none is labeled realized full-cycle profit.

The UI retains only the newest monitoring message per animation frame, memoizes monitoring panels and keeps callback/precision props stable. Expiry timeouts replace polling render clocks. Repeated unchanged history results reuse state. Saving settings does not reconnect the independent authenticated trading WebSocket. Old/out-of-order monitoring sessions are ignored. Last valid account cards and totals stay mounted through transient outages and are marked Delayed; last comparisons remain visible with a delayed marker; fresh ticket and quote checks remain authoritative on the execution workers. Chart buffers compact flat runs, preserve real observed continuity and use axis hysteresis to avoid rescaling back and forth on each quote. Display coalescing never throttles the server's execution decisions.

Isolated browser verification injects 2,000 monitoring messages, checks bounded DOM mutations and stable card identities, simulates monitoring failure/recovery, and verifies stale close controls stay disabled. It also checks that saving does not reconnect the trading socket. These checks use fake adapters and never open/close live positions.

Daily price extrema are accumulated from every valid received monitoring message before frame coalescing, so a discrepancy visible for just one intermediate tick is retained even when only the final price is painted. The burst test verifies such an intermediate negative extreme. On Windows the LP/synthetic UTC clock uses GetSystemTimePreciseAsFileTime and matching performance-counter domains for quote arrival age, avoiding the coarse epoch timer on older Python runtimes.

## Independent account quote loop

Quote reads now use a separate persistent Manager owner/session from position and account RPCs. The quote loop targets 20 ms (ROUTER_ACCOUNT_QUOTE_INTERVAL_MS, 10-1000 ms), reads only the saved account-group symbols from the SDK's pumped cache, and publishes on tick/status changes with a 250 ms liveness refresh. It does not fabricate new source timestamps or make broker ticks arrive faster. Source age and quote-cache age are separate from PnL age.

Account-group mappings come from validated PnL metadata and are bounded to ten seconds without revalidation. Metadata refresh batches the two account lookups into one UserRequestByLogins RPC and uses pumped GroupGet where available, falling back to GroupRequest only when necessary. Quote sessions reconnect after sustained missing data. Configuration/credential changes invalidate mapping reuse. Risk sampling still uses its existing position/deal reconciliation path and execution freshness checks are unchanged.

The browser treats quote freshness independently of position freshness: a delayed PnL read does not blank the comparison or split a valid price curve. Last-known quote levels may be held during short delays, clearly marked Delayed/Last quote; invalid/crossed data and long observation interruptions still break continuity. Hidden tabs do not add artificial invalid samples, and chart buffers retain up to 3,600 observations.

Pairs means the number of paired submissions: one pair=one order on each of the two saved accounts. Three pairs=6 orders, run one pair at a time with concurrent legs. A tooltip now explains the count beside the selector.

When LP feeds are unconfigured, Arbitrage shows the saved MT5 account price monitor and comparison. Unconfigured LP pricing/risk placeholder panels are hidden; LP mapping and cost inputs remain available. Account quotes are not presented as verified LP liquidity, execution, or net-profit opportunities. LP monitoring and execution still require valid source configuration and all execution capabilities.

While the existing manual Trade mode is enabled, the account feed stays warm without viewers: cached quotes are checked every 250 ms and account/position metadata refreshes approximately every five seconds. Opening the monitor wakes the fast loop immediately. With Trade mode off and no viewers, sampling remains demand-driven. This avoids showing an old idle cache as a newly connected live feed.

Brief quote expiry or an invalid update no longer replaces the comparison with dashes. The display holds the last valid comparison for the same account/symbol pair and marks it Delayed; held values never update daily extrema or authorize execution. Known quote levels are retained in chart continuity through transient invalid/missing updates, while source status remains visible. Close requests remain available for known tickets during display delays; the server still rechecks ownership, exact remaining volume, close flags and fresh quotes before either send.

Running positions lists each selected account/symbol ticket with its entry and current prices, floating PnL, swap and net PnL from MT5. Net PnL here includes swap, excludes commissions and closed trades. Quote updates do not rebuild this table when position data is unchanged.

Close validation uses a fresh ticket/account/direction/volume check at the final two-leg barrier. Confirmed closes request an immediate position refresh; cached tickets cannot be submitted again until a position read starts after confirmation. DONE responses without tickets use exact, full-volume deal identity before reporting a fill; ambiguous results still require reconciliation. SDK, broker acknowledgement, and ticket-confirmation timings are displayed separately in milliseconds.

Running-position rows are grouped by the opening pair recorded in the latest 100 journal entries, with exact account, symbol, hashed client comment and order/position ticket matching. Each verified two-account pair has a Close pair button, pair net PnL (sum) and signed PnL difference (Account 1 minus Account 2). Unmatched positions remain visible as Unpaired; they are never paired by row order. Footer totals include all displayed open positions, including unmatched tickets; sums/differences are unavailable across different currencies. Pair closes reuse ticket-specific concurrent two-leg execution and reconciliation controls.

Close latency: periodic trading heartbeat RPCs defer while the pair dispatcher is active. Both sends remain concurrent. The FULL-synchronous pre-send intent and final pair outcome are retained; redundant per-leg commits between callbacks are removed. A crash before final persistence leaves the durable intent unresolved and requires reconciliation. Journal results include prepare_ms, validation_ms and journal_ms to distinguish local preparation from broker acknowledgement and confirmation. No microsecond broker-fill guarantee is made.

Close reliability: unsaved opening-form edits do not block exits; close requests use the saved account/symbol configuration plus the selected live ticket, side and remaining lots. Close preparation can wait up to five seconds for the other preflight, then requires a fresh authoritative ticket check and fresh quote. This establishes a new close-price anchor and renews the one-second dispatch window. Stale/crossed quotes and moves beyond the configured deviation after final validation still reject without sending. Both final checks finish before any send. Refusal messages include the failing leg and reason and are shown beside running positions.

Lot size is now an explicit per-order parameter: editing only lots keeps the opening action available and does not require saving/re-enabling the preset. Saved default lots are unchanged unless Save settings is used. Accounts, symbols, direction, deviation and execution mode must still match the enabled preset. Native preflight enforces the selected account-group symbol minimum, maximum, step and exact volume; MT5 server margin checks remain enabled.

Pending-close recovery continuously polls the durable result by its existing request ID, including when a WebSocket result is missed. An in-progress/unknown read does not stop later checks; a confirmed terminal result updates only its request without resending. Confirmed closes also have an HTTP snapshot fallback while awaiting a newer position read, so missing position-stream messages do not leave Refreshing stuck. Uncertain tickets remain reserved for reconciliation.

Close buttons use operator access and the dedicated trading connection, independently of the general dashboard status WebSocket. A visible close-block reason distinguishes connection, pending-request, changed-settings and Trade-mode blocks. Missing pending IDs can be recovered under the execution lock: existing journal outcomes are returned unchanged, while absent IDs receive a durable cancelled-before-submission record that prevents delayed socket commands with that ID from ever sending. The same rule applies to absent batch IDs under the batch lock. Unknown or partial existing outcomes still require broker reconciliation.

The Bridge execution switch cannot be turned on while bridge_available is false; a saved Bridge selection can always be switched off when normal controls are ready. This reflects the current connector: quote/configuration support exists, but live Bridge order dispatch and authoritative reconciliation are not implemented. No fallback sends Manager orders while Bridge is selected.

Execution diagnostics: refused WebSocket requests log their bounded request ID and controlled reason. Validation payloads are not logged. Trading-status, result-recovery and HTTP position-fallback reads time out after five seconds and can retry. Dashboard/trading socket callbacks ignore superseded sessions; malformed JSON reconnects without clearing an uncertain pending request. Connection-reset tracebacks during Windows socket shutdown do not establish that MT5 execution failed; compare with the durable trade journal and authoritative broker result.

Running positions expose stable leg_id values as account-ticket, including externally opened positions. Each verified two-leg opening trade has one shared Trade N checkbox spanning both position rows. Selecting one trade enables Close both; selecting multiple trades enables Close selected, using the existing durable close-batch route. Browser-persisted trade numbers remain stable as new trades arrive. Missing or unmatched legs cannot be selected as a complete trade. Close pair remains available for verified original pairs. Close all captures up to 200 displayed tickets for the saved accounts/symbols and journals the complete immutable close plan before dispatch. Rounds send at most one ticket per dedicated account connection concurrently, followed by any single-account remainder. Each ticket retains fresh account/direction/volume/quote checks. Close batches use up to four in-flight rounds and continue independent tickets after a rejected, partial or unknown result; affected uncertain tickets remain reserved. Before each round, an authoritative ticket snapshot skips already-closed positions and shrinks close volume to confirmed remaining volume. Increased volume, changed ownership or unavailable snapshots are refused for that ticket. A valid counterpart can still be processed independently. Duplicate batch IDs replay results without new sends; interrupted plans never resume automatically. Positions opened after the click are not included.

Price comparison includes a right-aligned Place both trades action (or Place N pairs for the configured batch count). It submits the existing order form through requestSubmit(), preserving native lot/required-field validation, current directions and lots, readiness gates and duplicate-submission protection. It uses the same dispatch path as the original top button.


## Independent asynchronous execution

`execution_queue.py` accepts each request durably through POST `/api/manual-trade/requests` and returns HTTP 202 with its unique ID. Acceptance is not a fill. GET on the same path returns independent statuses and current ticket reservations; `/ws/execution-requests` pushes versioned status changes immediately, with HTTP polling retained as recovery. Every HTTP and legacy WebSocket execution path uses this coordinator. Browser disconnects do not cancel admitted work. Missing IDs are durably cancelled before a delayed command can execute; an existing request is never blindly cleared or retried.

The previous full-round-trip global dispatcher lock is replaced by a short preparation/send gate. This protects each account adapter's prepared slot until DealerSend has been invoked on both owner threads. Broker acknowledgements, fill reconciliation and SQLite intent/outcome writes run outside the main event loop; confirmation RPCs cannot enter another request's final validation/send window; acknowledgement waits do not hold that gate. MT5 ManagerAPI calls stay on their original dedicated account threads. No account switching or concurrent calls on a ManagerAPI instance are introduced.

`execution_positions` reserves account/ticket identities atomically. Duplicate IDs return their existing request, while changed payloads using an existing ID are refused. Independent pairs may execute while earlier acknowledgements remain pending. Close all skips tickets already reserved by another request and reserves its own remaining immutable plan. Definite filled/rejected outcomes release their reservations; ambiguous results remain reserved. Authoritatively reconciled partial results permit a new, explicit close using the position's current remaining volume. Restart restores unresolved reservations and never resumes interrupted batches automatically.

The UI tracks requests and failures by ID, with per-trade Pending, Closing, Closed, Partially Closed and Failed feedback. Opening, Close all, selected closes and unrelated pairs do not inherit another request's loading state. Opening form fields remain editable; saving routing configuration still waits for active work. Position rows disappear only from real MT5 snapshots, and a lone remaining leg retains its original Trade number with a partial-exposure warning and Close remaining action. Prices and PnL use their independent streams.

Validation: `router.tests.test_execution_queue` uses acknowledgement barriers to prove concurrent independent sends, duplicate prevention, scoped uncertain recovery, Close all overlap and restart behavior. `router.tests.concurrent_ui_acceptance` holds fake broker results while submitting Trade 5/7/8, opening another pair, updating live prices/PnL and invoking Close all. It verifies all eight close tickets are sent once, with the deliberately rejected remaining leg retained. No live broker is used by these checks.

The legacy manual-state blocked_request value is diagnostic only; it no longer disables live_ready or unrelated controls. Position reservations returned by the execution-request API are authoritative for close conflicts. Final quote validation renews a one-second dispatch window within a bounded five-second preparation lifetime, without widening the configured deviation or quote-age limits. Confirmation RPCs use the same short gate to avoid entering another request's validated send window.

Confirmation RPCs share a reader phase: both account-owner threads can reconcile concurrently, while preparation and sends retain an exclusive phase. This removes serialization across distinct ManagerAPI connections without allowing confirmation work into a validated send window. A delayed execution quote triggers at most one read-only clock refresh and immediate tick re-read when calibration is older than one second. The 2000 ms age-plus-uncertainty bound and crossed-price checks remain unchanged. Refusals report the symbol, measured age and uncertainty; live price status tooltips show the same freshness components.

A separate read-only ManagerAPI worker keeps saved-account permissions and symbol execution specifications warm. It publishes copied scalar snapshots scoped to the exact connection credentials, account and symbol. Snapshots expire five seconds after sampling begins; misses use the existing owner-thread metadata requests. Permission, lot, quote and final close-ticket checks still apply. The worker never sends orders. This removes cold metadata RPCs from the usual click path, but broker acknowledgements and confirmed deal lookup still require network round trips; microsecond local dispatch is not a microsecond fill guarantee.

PnL valuation also has a dedicated native position-pumping connection (users, positions, symbols and groups), independent of server position requests. PositionSync is required before cache reads. Broker-reported Profit, Storage and mark prices refresh on position events or a 20 ms cache-read target, with unchanged notifications coalesced. Streamed totals replace valuation only for exactly matching authoritative ticket/account/symbol/side/volume/entry membership, a matching connection and revision, a sub-500 ms cache sample, and a sub-1000 ms authoritative sample. Authoritative requests still govern opening/closing membership and close-confirmation timestamps. Cache failure or mismatch falls back to server snapshots. Older HTTP refreshes cannot overwrite newer WebSocket sequences.

Limit entries: choose Limit; no manual price entry is required. On submission, a missing limit price selects a passive price below Bid for buys and above Ask for sells, using max(one tick, StopsLevel times Point) plus Limit buffer points times Point and outward tick rounding. The buffer uses the preset deviation_points value (default 20); UI labels it Limit buffer in Limit mode. Final checks require automatic prices to remain outside the spread by at least the broker minimum/one tick. Broker-side movement can still cause rejection, and there is no automatic retry or compensating trade. Selection is fixed through validation and dispatch, and the exact selected prices are journaled before either send. One pair per request. Orders use native TA_DEALER_ORD_PENDING, buy/sell limit types, RETURN filling and GTC where the symbol permits it. Preflight checks volume, permissions, supported order/expiry flags, tick alignment, current Bid/Ask, and stop distance. Final validation preserves the fixed limit prices. A placed acknowledgement is confirmed against the exact active MT5 order ticket, account, symbol, hashed request comment, type, price and initial/remaining volume; it is never reported as a fill. The two pending orders may fill independently. Pending cancellation/modification remains in MT5. Partial placement stays uncertain and is never automatically retried. No live limit orders were sent during verification.
Completed partial-close requests support a read-only Check exposure action against the original tickets. No warning is cleared from absence alone when broker outcomes remain unknown. Verified absence marks exposure resolved and hides the active warning, preserving the original partial-close history and error in the Execution log.

Incomplete opening pairs also have Check exposure. It requires filled/rejected broker outcomes; pending and ambiguous orders cannot be cleared. Each filled leg must be proven by its exact full-volume deal, account, symbol, direction and order. The server checks for an active original order and queries the exact PositionID from that deal. Only absence of all original open positions marks exposure resolved; historical outcomes remain unchanged. Multi-deal fills that need broader proof fail closed for further reconciliation.

Automatic compensation is enabled for newly admitted opening pairs. Its policy is saved with each request; historical requests are never enrolled implicitly. Incomplete results create a durable recovery record. A dedicated read-only, non-pumping session reconciles the exact original order and deals without occupying execution-owner threads. A confirmed failed/terminal partial leg triggers cancellation of a still-pending counterpart, followed by another read to handle cancellation/fill races. Verified attributable fills on hedging accounts close through the normal durable close queue and its position reservations. Netting, unrelated volume, ambiguous outcomes, changed credentials or stopped trading controls block sends. Cancellation intents and deterministic close IDs prevent automatic resend after restart or uncertainty. Recovery closes that fail retain exposure and an alert; no loss cap is guaranteed. Current status and recovery outcome appear per request, with original execution evidence preserved.
Service startup bounds OPENBLAS/OMP/MKL/NUMEXPR thread counts to one. Read-only probes measured roughly 437 MB versus 83 MB for otherwise comparable non-pumping native connections. SDK callback references are released after definitive reconciliation. GET /api/system/resources exposes a bounded 360-sample process-private/RSS/Windows-commit series and peak usage; low memory headroom is logged without automatically killing processes.


### Resolved incidents and duplicate warnings (2026-12-08)

A successful authoritative Check exposure retains the original execution status and audit trail but marks the incident exposure-resolved. Recovery workers stop before inspecting or trading a resolved request, including when trade mode is paused. The dashboard emits one active warning for a batch rather than repeating each already-covered child; a child warning remains if its batch is missing, completed or exposure-resolved. Historical outcomes remain available in the execution log. Retcode 10013 is labelled Invalid request; this label is not proof of the server-side rejection cause.


Resolved execution-log entries show Exposure resolved with the original result and error retained in expandable details. An authoritative empty exposure check also finalizes an existing recovery record; stale worker writes cannot restore a reconciling status over resolved exposure. Original broker outcomes are not relabelled filled. Preflight performs at most one read-only clock calibration and quote reread after a freshness failure, even when the prior calibration was recent; the two-second freshness bound and final dispatch check are unchanged.


### Broker-clock recovery history fix

The read-only recovery session does not run the trading heartbeat. Its recovery order-history lookup previously fell back to host time when no calibrated clock existed, even though ordinary reconciliation fetched the MT5 server time. A recent broker-clock-stamped order could therefore be missed and remain reconciling. Both paths now share one history-window calculation that includes host and broker clock domains, refreshing missing/expired clock information with a read-only TimeServerRequest. All exact account, order, comment, side, volume and position ownership checks remain required. Tests cover missing and expired clocks with a two-hour broker offset. A read-only probe of request 411265a1 changed from known=false to both terminal outcomes with no remaining attributable exposure after the fix. This fixes the recovery wait; it does not change or explain the original 10013 server rejection.


### Burst execution and bounded hedge recovery (2026-12-10)

Both legs still prepare/validate concurrently and invoke their dedicated MT5 owner threads concurrently. The shared preparation/send gate remains necessary to protect prepared SDK slots and account ownership. Confirmations run outside that exclusive send phase. Recovery work now takes priority over waiting normal submissions, without interrupting an already-entered send phase. An event wakes the bounded worker pool immediately when a slot becomes free; confirmed recovery transitions do not wait for the polling interval. Unknown outcomes and unavailable connections retain a bounded read-check cadence, never a blind send loop.

New admissions snapshot `recovery_policy` and the encrypted-settings connection fingerprint into the durable request. Recovery survives restart with deterministic child IDs, preserved parent/leg mappings and the original policy. Batch openings enroll each incomplete child independently. Unknown recovery-entry replies are reconciled against their original order/deal history. A finalized preflight failure with no pre-send journal intent is distinguished from a possibly-sent operation. Stale or missing proof never permits a duplicate retry.

`ManualTradeSettings.recovery_policy` accepts:

```json
{
  "mode": "flatten",
  "max_attempts": 3,
  "max_age_seconds": 30,
  "max_recovery_lots": "1",
  "workers": 4
}
```

Supply this object alongside the existing revision, two legs and execution mode in the authenticated `POST /api/manual-trade` settings request. GET `/api/manual-trade` returns it. Saving settings disarms trading as before. Omitting this field preserves an existing policy. Limits are validated: 1–10 attempts per leg/close, up to 300 seconds, positive finite lot limit and 1–16 workers. The saved policy is not retroactively applied to older requests; old recovery records retain the prior one-attempt close policy.

The default `flatten` mode preserves the previous compensation strategy. Confirmed terminal partial/rejected recovery closes can retry only the exact fresh residual tickets and current volume, after authoritative history proof and reservation reconciliation. An uncertain close is never resent and a successful close is never reopened. Permanent configuration/permission/volume errors require review. Missing broker error classifications fail closed.

Newly enrolled direct Close pair/Close all requests also support bounded residual retries. The close observer wakes on execution events, obtains terminal history and fresh exact-ticket exposure, then journals a deterministic retry child before admission. A durable child registry prevents recursive retry trees and prevents this mechanism from competing with opening-pair compensation. Each retry is subject to current trade/stop controls, original ticket ownership, original maximum volume, the policy lot/age/attempt limits and the normal position reservation checks. Historical requests without an admitted policy remain read-only observations.

The opt-in `complete` mode repairs a failed market-entry leg up to its original target, using Decimal missing volume (`original target - cumulative authoritative fills`). Both original orders must be terminal first. Each repair has a unique persisted child ID; its original account, symbol, side, deviation and lot cap are validated again before dispatch. Transient terminal rejection codes eligible for entry retry are 10004, 10006, 10020, 10021 and 10024; a proved pre-send refusal is also eligible. Native preflight still enforces current permissions, quotes, prices, contract/volume limits and stops.

Completion requires attributable open source positions to match cumulative historical fills. An external/user close or changed volume never causes a leg to reopen. Source positions are reserved against concurrent dashboard closes while repair is in flight. Exhausted/permanent completion failures fall back to the existing flatten strategy within its limits; otherwise remaining exposure is reported for attention. A parent-only empty-exposure check cannot clear an incident that has recovery children. Historical original outcomes remain unchanged; recovery status and child history explain completion separately.

Verified recovery-position attribution uses the original parent ID. Split fills can contribute several exact tickets to one displayed trade; selection and close actions include all verified mapped tickets. Group PnL differences aggregate each account's positions before subtracting, preserving the existing formulas. Unverified/ambiguous tickets remain visible without guessed ownership.

Only configured original exposure ratios are restored. Gold spot/futures basis, contract differences, currency conversion and economic equivalence still require verified specifications; matching lots alone is not proof of a risk-free hedge. The unverified live FxCubic/LP execution route remains blocked. These changes do not substitute Manager dealer execution for FxCubic routing, broaden quote-age thresholds, change direction/entry signals, or add an unsafe netting-account flatten operation.

Offline verification commands:

```powershell
.\.venv\Scripts\python.exe -m router.tests.run_full_suite --exclude-audit-matrix
.\.venv\Scripts\python.exe -m router.tests.run_hft_stress
```

The stress runner uses temporary journals and fake brokers, blocks the live SDK and writes `data/test-reports/hft-burst.json`. It submits a reproducible 200-pair burst with duplicate client submissions, expecting exactly one original send per leg and one failed-leg repair per pair. Its timings include local journaling, queueing and simulation; they do not measure live MT5 or FxCubic latency and do not certify HFT capacity.

The standalone stress runner disables unittest's asyncio debug instrumentation to match production loop settings; the ordinary regression suite retains its debug checks. The existing multi-pair batch stop-on-failure rule is preserved, with unattempted slots retained in its count/results. Independent client-request bursts are exercised separately.

### Bulk closing under rapid submissions (2026-12-09)

Audit candidate verification is documented in `data/test-reports/trading-system-audit-20261209.html` with machine-readable evidence alongside it. These source changes are staged; the audit does not authorize a production restart or live test orders.

Full-fill acknowledgements for closes now require an authoritative exact-ticket position check. Residual volume remains visible; unavailable proof remains uncertain. A bounded read-only close observer reconciles history and exposure independently without submitting replacement orders. A failed close never reopens a closed leg. Terminal residual exposure can be closed through a fresh scoped request using its current volume.

Durable source indexing and server-bound deal-to-position proofs preserve trade attribution beyond the last 100 displayed results. A surviving second-account leg retains its trade identity and can be selected with Close remaining; unmatched exact tickets expose Close position. Admission generations fence stop/re-arm races. HTTP gateway failures retain request identity for reconciliation rather than creating duplicate orders. Transactional completion and exposure proofs preserve newer broker facts and per-position reservations.

Close all previously stopped the entire batch on the first non-filled round or preflight exception, leaving later tickets unattempted. It now records every processed round and persists preflight errors, already-closed tickets and snapshot failures separately. A completed batch means all requested snapshots/rounds confirmed closed; partial means all independent rounds were attempted and some require review. Completed counts indicate rounds processed, not successful fills. No already-closed ticket is reported as a new fill. The immutable plan fixes ticket/account/symbol/direction and maximum requested volume; it never includes positions opened later. Unknown outcomes are not automatically resent, failed closes never reopen another leg, and duplicate batch IDs never replay execution.

Tests use fake brokers and temporary journals to verify four rounds dispatch before acknowledgements, overlapping close requests, missing/changed/increased/shrunk positions, independent progress after errors, unknown-ticket reservations and 12 rapid opening pairs without prepared-slot collisions. Stale source quotes still reject new execution; genuine 2.5?4.9 second quote gaps cannot safely be treated as executable prices.
