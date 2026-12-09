# Cross-LP arbitrage: calculations, qualification and execution boundary

Open the **Arbitrage** tab at `http://127.0.0.1:8091`. **Dual Trade** remains the
separate manual two-account MT5 route. An MT5 fill is not evidence of execution
on a named LP. No ordinary MT5 order is used as a fallback for a blocked LP order.

## Account and symbol setup

Search an exact MT5 login, or append `*` to a numeric prefix of at least three
digits. Exact matches avoid a whole-login-directory request. Prefix results use
a cached login-ID list and a bounded batch of account details. No account list
is scanned on a timer. Searches run on their own Manager session, independently
of quote output and order-owner threads.

After choosing an account, search its group-specific tradable symbols. The
directory retrieves contract size, lot step, allowed volume range and price
increment for that account/symbol. **Use MT5 size, step and tick** explicitly
copies these values into a strategy draft. Loading a saved strategy never
silently overwrites its verified LP settings. LP instrument/quantity equivalence
still needs verification; broker-side metadata alone cannot prove it.

The operator selects trading logins, symbols and lot sizes in the UI. The
application does not guess live trade targets or volumes.

## Exact arithmetic

Calculations use an 80-digit local Decimal context and a common quote/cost currency. Both
symbols must represent the same economic instrument, including maturity and
price units. Spot/futures basis is not certified arbitrage merely because the
symbols share an underlying asset. No implicit FX conversion is performed.

Let `Q` be equal base units on each leg:

```text
Q     = LP1_lots * LP1_contract_size
lots2 = Q / LP2_contract_size

edge_A = Bid_LP2 - Ask_LP1       # buy LP1, sell LP2
edge_B = Bid_LP1 - Ask_LP2       # buy LP2, sell LP1
gross_cash_d = Q * edge_d
```

Both lot quantities must match their exact lot steps. Quantities are never
silently rounded into unequal exposure. Quote prices must match each LP's
configured price increment. An execution adapter must verify those increments
and convert the logical lot/base-unit quantities into the LP protocol's actual
contract units.

For each direction, cash costs are calculated separately:

```text
cash_cost_i = lots_i * (commission_i + fees_i + financing_i + execution_cost_i)
entry_slippage_cash_i = Q * entry_slippage_price_reserve_i
future_exit_reserve_cash = Q * future_exit_cost_per_unit

all_costs_d = sum(cash_cost_i + entry_slippage_cash_i) + future_exit_reserve_cash
modeled_net_d = gross_cash_d - all_costs_d
break_even_edge_d = all_costs_d / Q
required_edge_d = (all_costs_d + minimum_profit) / Q
```

Commission, fees, financing and execution costs cover the intended full trade
cycle and holding horizon. Optional buy/sell financing and entry-slippage
overrides replace the generic reserves for that LP. Blank overrides inherit the
generic value; explicit zero is a real configured zero. Financing reserves are
nonnegative; expected rebates are not used to manufacture a qualifying edge.

Entry spreads are already included in the executable Bid/Ask comparison and
are not subtracted twice. The future exit reserve must cover the anticipated
opposite-quote basis/spread and exit slippage. Fee and financing schedules and
the exit assumption must be reviewed before any signal can qualify.

## Bounded entry prices

For a chosen direction and verified tick increments:

```text
buy_cap    = floor_to_tick(entry_ask + buy_entry_slippage_reserve)
sell_floor = ceil_to_tick(entry_bid - sell_entry_slippage_reserve)

net_at_limits = Q * (sell_floor - buy_cap)
                - (all_costs - entry_slippage_cash)
```

Rounding never increases an adverse-price allowance. Both the modeled net and
net at the entry limits must meet the minimum. A supported adapter must actually
enforce these bounds; setting a price on a market request does not certify a
limit. Firm executable size must cover all base units at the qualifying prices.
Insufficient top-of-book size is rejected rather than assuming unlimited depth.

The lowest fresh displayed Ask and highest fresh displayed Bid are shown with
their LP IDs. These are displayed prices, not a guarantee of executable size or
attainable broker fills.

## Entry edge is not immediately realized profit

For Direction A, closing the hedge requires selling LP1 Bid and buying LP2 Ask.
Using current opposite quotes:

```text
close_now_gross_A = Q * [(Bid_LP1 - entry_Ask_LP1)
                        + (entry_Bid_LP2 - Ask_LP2)]
close_now_net_A = close_now_gross_A
                 - (all_costs_A - assumed_future_exit_reserve_cash)
```

Direction B reverses the LP roles. The dashboard displays close-now net
separately. With ordinary uncrossed markets, immediate entry/exit consumes both
venues' spreads even when the cross-LP entry edge looks attractive. Future
convergence, settlement/inventory transfer and a valid exit mechanism cannot be
assumed from the entry quote alone.

When authoritative entry fills arrive, actual fill prices replace entry-price
slippage assumptions. The journal records **fill-based projected net** after
remaining configured costs, without subtracting entry slippage a second time.
This remains an estimate with a future exit assumption, not realized P&L.
Actual reported P&L is read independently from MT5 positions and deals.

## Market and execution qualification

Qualification rejects missing or crossed quotes, out-of-grid prices, stale
arrival/source timestamps, excessive source age, feed latency, clock uncertainty
or LP timestamp skew. Duplicate packets do not refresh freshness. Out-of-order
source timestamps are ignored. Bridge disconnect/reset clears quote state and
disarms automation. Browser disconnect does not control strategy lifetime.

The connector now preserves the documented `bid_size` and `offer_size` fields.
They are displayed as **raw Bridge sizes**. Their units and firmness are not
assumed; in particular, zero never means unlimited executable liquidity. Only a
verified transport's depth decoder can populate normalized firm base-unit size.
The SDK's Hub clock calibration does not by itself certify every LP's timestamp
provenance; the transport must verify that contract too.

Automation additionally requires server-side capabilities for LP-specific
routing, executable size, bounded orders, authoritative execution reports,
complete reconciliation/replay, the MT5 account mapping, source-clock provenance
and a valid exit policy. Configuration and browser requests cannot turn those
capabilities on. The shipped `BridgeLPTransport` reports them unavailable.

The installed FxCubic SDK supports `SendOrders`, and the product advertises
parallel provider execution and depth aggregation. Neither establishes this
installation's final-fill/replay semantics, firm quantity units or account route
bindings. See the [vendor technology description](https://fxcubic.com/technology/)
and the local [SDK review](../bridge/docs/OFFICIAL_SDK_REVIEW.md). Parent takeover
and MT5-parent completion are not prerequisites for this independent strategy;
the standalone LP depth, routing, bounded-send, fill and replay contracts still
must be supplied and verified.

**Current state:** live quote monitoring, calculations, controls, journal and
the execution coordinator are implemented. A positive price signal is labeled
indicative. Real automatic LP orders remain unavailable on this adapter. No
paper mode or invented fill is presented as live execution.

## Risk and recovery

A separate Manager session reads positions for only the two configured account
logins. Gross exposure is the sum of buy and sell base units for the mapped
symbols, not the net of offsetting legs. The proposed pair adds `2 * Q` to this
gross exposure. Current account-group contract sizes must match the mappings.
Journal reservations cover in-flight/unknown outcomes and fills newer than the
position query, preventing rapid orders from outrunning a slower risk refresh.

The loss guard uses this explicit conservative definition:

```text
loss_guard = max(0, -(UTC_today_booked_trading_PnL + current_account_floating_net))
```

Booked trading P&L includes reported trade profit, commission, swap, fees and
posted trading/financing charges. Cash deposits, withdrawals, credits, bonuses
and balance corrections are excluded. Floating net includes all current
positions on both accounts, including other symbols. This is not an
equity-change-since-midnight calculation: overnight floating losses remain in
the guard rather than resetting away. No cross-currency sums are allowed.

Risk reads target 500 ms, and stale/mismatched-revision or changed-session data
cannot authorize an order. The risk limit also reserves the modeled costs of
the proposed trade. Hitting the loss limit disarms the strategy and requires
explicit rearming; reconnect/restart never rearms it automatically. Cooldown and
per-minute pair limits apply. Emergency stop/Read mode stops new admissions;
already admitted legs finish/report independently because the venues are not
an atomic transaction.

Every pair intent and both child IDs are committed before dispatch in
`data/arbitrage-live.db`. A quote/config/direction fingerprint prevents repeating
the same opportunity. Each child report is saved as it arrives. A submit
acknowledgement is not a fill. Fill prices/quantities must be authoritative, and
an out-of-bound fill or modeled-profit shortfall becomes an execution breach.

Unknown, partial, mixed and breached outcomes stop new admissions and survive
restart. The journal records matched/unmatched base units. No original or
compensating order is blindly retried. Reconciliation requires a complete
authoritative two-leg replay with matching child identities. Only terminal,
known exposure may be explicitly acknowledged after review; an unknown/working
order cannot be acknowledged away. Acknowledgement does not close a position.

## API and implementation

- `GET/POST /api/arbitrage`: read/save revision-checked configuration.
- `/ws/arbitrage`: authenticated latest-state dashboard stream, about 50 ms.
- `POST /api/arbitrage/arm`: explicit arm/disarm; unavailable transports refuse.
- `GET /api/arbitrage/trades`: latest 30 durable pair admissions.
- `POST /api/arbitrage/trades/{id}/reconcile`: authoritative replay where supported.
- `GET /api/directory/options`: exact/prefix accounts or account-scoped symbols.
- `GET /api/directory/spec`: account-group contract, volume and price rules.

The Python modules are `router/arbitrage.py`, `router/arbitrage_risk.py` and
`router/mt5_directory.py`. LP subscriptions use the existing SDK connector and
do not require creating/publishing a synthetic MT5 symbol. Its independent
account-quote/P&L WebSocket retains server Bid/Ask and measured freshness.

Checks cover both formulas, cash-cost normalization, directional reserves,
non-decimal price ticks, close-now losses, firm liquidity qualification,
timestamps, risk freshness, equal sizing, concurrent dispatch, duplicate
protection, report breaches, restart latching and replay refusal. Real broker
latency, fill quality and profitability are not certified by those checks.

The mandatory execution capability list is checked explicitly; empty capability dictionaries and truthy non-boolean values do not establish support. After durable reservation, a final guard revalidates control generation, quote freshness/sequences and current risk, counting its own reservation once. A stale/reconfigured/stopped opportunity is journaled as not sent. Fill reconciliation also records observed entry slippage cash and projected profit headroom. All projected net values remain distinct from realized round-trip profit. Display frame coalescing and memoization do not change the engine's quote-driven execution loop.

The operator no longer enters an Economic instrument ID. The legacy instrument_id configuration field is optional and retained only for compatibility, not trusted to establish equivalence. Verified adapters attach an internal instrument_key from authoritative contract metadata to normalized quote/liquidity data. Both quote keys must be present and match for automated execution to qualify. Raw feed events cannot assert this key themselves. This removes the manual field without treating different maturities or unverified contracts as interchangeable.
