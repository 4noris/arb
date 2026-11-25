# XAUFUT Hub configuration procedure

**First confirm with FxCubic support how the bridge exclusively takes over the MT5 order and how it reports completion.** Do not use BaseOrders or an API Check predicate alone as evidence that the Hub will not also route the client order. Live sending remains blocked in this build.

The supplied v1.4 documentation does not establish exact UI labels/menus or side-source exclusion semantics. The following is a staged configuration procedure based on the documented JSON structure, not a claim that unverified UI behavior is supported.

1. In an isolated staging Hub, back up the complete configuration using the supported administrative interface. Record XAUFUT's current routes, pricing, handlers and runtime overrides. Leave XAUFUT disabled and its kill variable false. Do not change production.
2. Identify LP1's spot XAUUSD and LP2's active futures instrument. Verify bid/offer units, ounces/contract, steps, hours, roll dates, and quote timestamp/state fields. The example names are placeholders.
3. Create or inspect the base symbol `XAUFUT`. The API does not create a working MT5 instrument configuration by itself. Have the MT5 administrator configure digits, tick value, contract size, margin and trading sessions consistently with the two legs.
4. Under the base symbol's `settings.sources`, use the PDF section 5.5 structure: each source has `key.id`, `key.provider` and `settings` including `name`, `provider`, `enabled`, `priority_bid`, `priority_offer`. See `examples/desired-symbol.json`. It keeps the symbol disabled.
5. Prefer LP2 futures on bid and LP1 spot on offer. The example assigns futures `priority_bid:1, priority_offer:2` and spot `priority_bid:2, priority_offer:1`, **assuming lower values win**. Confirm the ordering direction with support and staging quotes. Changing priority is not proof of side exclusion.
6. Confirm whether a source can be excluded from only one side. The supplied PDF does not document exclusion, failover or sentinel values. If it cannot, configure a certified synthetic or pricing-group source that produces futures bid / spot ask with explicit side provenance. Keep XAUFUT disabled when either source is unhealthy; never silently substitute the opposite LP.
7. With support, configure a book/no-route handler or equivalent that prevents native XAUFUT LP execution while allowing the bridge's explicit child symbols/providers to execute. Exact handler configuration and client acknowledgment mechanics are **unconfirmed**. Ensure API-origin children are excluded from the parent trigger to prevent recursion. A NotifyOnly predicate does not itself suppress routing.
8. Choose OrderStream or RuleCheck only after ownership is proven. OnOrderCheck Handler/Route/NotifyOnly is documented as a synchronous Boolean rule check, not a deferred fill callback. Both strategies currently refuse activation.
9. Subscribe to BasePrices XAUFUT, ProviderPrices spot/provider LP1 and futures/provider LP2, plus BaseOrders, ProviderOrders, States and `user.XAUFUT.Enabled`. Test disconnect/reconnect, snapshot staleness and kill-variable handling before testing orders.
10. Confirm published bid equals futures bid and offer equals spot offer within tolerance. Test missing feeds and crossed/locked quotes. Normal positive futures basis can produce bid above ask; **do not disable the cross guard** to force the requested instrument to trade. Agree a different pricing model with the business if needed.
11. After every blocker in OPEN_QUESTIONS is resolved, certify both BUY/SELL and all failure/late-fill cases in staging, including MT5 client completion. Only then implement/enable the real execution adapter. No enablement flag in this build bypasses the blocker.

## Configuration tool

Uses `GetConfig("symbols\\XAUFUT")` (PDF 4.4), correlated by UID. It prints current/desired JSON and a path diff. `--apply` backs up the current symbol JSON to a new file and flushes it to disk **before** calling SetConfig. The write envelope is the PDF 4.5 structure: `{set:[{symbols:[<single XAUFUT object>]}]}`. It cannot write another symbol key or delete a section. It checks the response status and prints a readback; compare normalization/version changes manually.

```powershell
# Configure endpoint and credential environment references in a private settings file first.
.\HubConfigApplier\bin\Release\net48\HubConfigApplier.exe appsettings.private.json examples/desired-symbol.json
# Only after reviewing the diff and verifying the complete desired object in staging:
.\HubConfigApplier\bin\Release\net48\HubConfigApplier.exe appsettings.private.json examples/desired-symbol.json --apply
```

The sample desired object is intentionally incomplete relative to a real symbol. Merge source priority changes into the full retrieved object and preserve unrelated settings/keys before applying. Whether SetConfig merges or replaces omitted properties is not proven here. The tool never ran against a Hub during development. Unknown/time-out SetConfig outcomes require readback and manual review, not a blind retry.
