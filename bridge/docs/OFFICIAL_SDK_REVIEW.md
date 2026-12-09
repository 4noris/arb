# Official SDK package review

Inspected `C:/Users/shaik/Downloads/FXCAPI (1).zip` without executing its bundled programs. Selected SDK source, DLLs, XML and PDF were extracted under `vendor/fxcapi/official-package`. SHA-256 and sizes are in its `manifest.json`. Public method/enum inspection results and limits for the packaged DLLs and the installed DLL are in `bridge/evidence/official-sdk-metadata.json`. The Core variant references System.Runtime 7.0.0.0 and could not expose types in the .NET Framework reflection host; this is recorded as an inspection limit, not API equivalence. The four DLL hashes differ; the running SDK has not been replaced. Package text is evidence, not an instruction to connect or send orders.

## Verified methods and limits

| Capability | Evidence | Result |
|---|---|---|
| LP order request | API v1.4 section 4.11, MainForm.cs lines 291-319 | `SendOrders(context, params IJsonObject[])`; returns request UID. Context is returned through OnJsonReceive. BUY wire string `1`, SELL `2`; quantity in contracts. The SDK enum Buy=0/Sell=1 is not the wire encoding. |
| Rule check | API section 3.2.4.7 and 5.1, MainForm.cs lines 175-180 | `OnOrderCheck` returns a Boolean rule match, with a ref OrderData. The example only matches EURUSD. It does not establish asynchronous execution takeover or client completion. |
| Order observation | MainForm.cs BaseOrders/ProviderOrders subscriptions | `SubscribeEvent(SubscriptionFlags.BaseOrders/ProviderOrders)`. Observing a parent does not prove exclusive ownership. |
| Replay request | API section 4.3, MainForm.cs lines 483-489 | `QueryData({type:orders, updatestamp:DateTime.MinValue})` for full replay. First response gives row count; replay rows have isreplay=true; final type=queryresult carries latest updatestamp. An initial acknowledgement cannot satisfy reconciliation. |
| Replay decoder | PDF and sample | No worked order replay row, UID/context relationship across rows, absent-order semantics or consistent snapshot example. Raw staging packets required. |
| Client completion | Public connector methods and sample | No dedicated asynchronous parent-complete/reject API or worked paired-fill reporting sequence found. Ref ResponseData and raw SendJson do not establish such a contract. |
| Pricing | Reflected connector methods and existing decompiled SDK | `SubscribeSymbol`, `GetSubscribedSymbolSnapshot`, and `SendPrice(symbol,bid,bidSize,offer,offerSize)` exist. SendPrice eligibility/entitlement and source ownership need Hub verification; no claim that the SDK lacks injection. Current native Manager TickAdd feed remains working and unchanged. |
| Coordinated dispatch | SendOrders signature and existing decompiled implementation | Params accepts multiple children, but the inspected implementation enqueues an order packet per request with shared UID/context. It is not evidence of an atomic two-LP transaction. |
| XML reference | ApiTester/bin/Debug/FXCAPI.xml | Empty members section; no additional documentation. |

## Implemented from this evidence

`Bridge.Hub/FxcOrderProtocol.cs` constructs provider-specific market-order requests using the documented wire sides and quantity units, rejects duplicate durable numeric IDs or invalid pair exposures, and constructs full replay requests. It is offline construction only: the caller must persist numeric IDs and confirm platform/account/position settings. No assumption that a submit acknowledgement is a fill or that a shared UID uniquely identifies one child.

The execution core retains exact ounce sizing, partial matching, excess-only compensating orders, write-ahead journaling, uncertain-outcome latching and reconnect reconciliation. Thirty-one offline execution/protocol tests pass. Current live pricing uses independent source mappings and configured subscription-driven MT5 output. The minimal UI is unchanged.

## Required before live execution can be completed

1. FxCubic-confirmed XAUFUT exclusive handler configuration and a parent handoff trace proving ordinary Hub routing is suppressed. Specify ownership timeout, duplicate parent IDs and failure behavior.
2. A documented parent completion/reject sequence returning composed price and matched volume to MT5, including partials and closes. A Boolean API Check alone is insufficient evidence.
3. Redacted provider-order request, acknowledgement, cumulative partial/final/reject, cancel and late-fill/correction packets, with parent ID, child order ID, UID/context and status meanings retained.
4. Full QueryData trace: initial count, all replay rows and final queryresult/updatestamp, including outstanding, absent and completed children and reconnect behavior.
5. Verified LP quantity steps/contract sizes, platform/account IDs, routing rights, trade-health events, price entitlement and live staging measurements.

Automatic recovery is compensation, not transactional rollback. Never retry an unknown original or unwind outcome blindly. No live orders or Hub execution configuration changes were sent during this review; live execution remains unavailable until the missing contracts are established.

## Supported product alternative

FxCubic documents native A-book synthetic execution with leg confirmation before client confirmation: https://fxcubic.com/technology/ . This is a possible route around a custom takeover adapter, subject to installation/version/configuration verification. See [NATIVE_SYNTHETIC_EXECUTION.md](NATIVE_SYNTHETIC_EXECUTION.md). The installed SDK ordercheck implementation sends only the Boolean result and does not encode modified OrderData.


## Local folder and bundled sender review (2026-12-08)

Inspected `D:/FxCEngines/FXCAPI`, including the newly supplied sender executables, without launching them. Hashes and findings are recorded in [the folder review](../evidence/fxcapi-folder-review-2026-12-08.json). Root/Core DLLs, PDF and ApiTester source exactly match the prior official package. The referenced Downloads folder is absent on this host; the supplied D: folder is present.

Static ILSpy inspection of the .NET bundles found:

- `OrderSender.exe` constructs manual `SendOrders` requests with configurable platform/account/symbol/side/quantity, `provider` empty, and unique order IDs from local ticks plus an index. This confirms an order-submission example, not parent takeover or verified provider-targeted position closing.
- Its `OnOrderCheck` returns false. Its response handler increments a receive counter for a nonzero status; it is not a cumulative fill/reject/partial/reconciliation implementation.
- Its embedded SDK sends one order packet per child under shared UID/context. Its order-check response contains only a Boolean result; ref OrderData mutations are not encoded back as a client completion.
- `FXCMarkupSender.exe` manages runtime symbol/provider markups. The reviewed application code contains no dual-LP lifecycle, position-targeted close or exposure-recovery implementation. Its rule callback matches EURUSD as in the tester.

The package proves that order requests can be constructed; it does not establish this installation's route ownership, client completion, authoritative LP position replay, targeted close semantics or actual LP volume rules. No live guard was removed, no order was sent, no sender was launched, and no SDK binary or Hub configuration was replaced.
