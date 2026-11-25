# Local SDK evidence

Source files: `../../vendor/fxcapi/FXCAPI.dll` and `FXCAPI v1.4.pdf`. MainForm.cs was not present. Inspection used reflection and ilspycmd 11.2.0.10050 locally; the full decompiled connector remains ignored under `bridge/evidence/` and is not a source dependency.

- PDF 4.3: orders QueryData with updatestamp, replay rows, final queryresult watermark.
- PDF 4.4/4.5: GetConfig path and nested set/symbols array envelope.
- PDF 4.8.1: SubscribeSymbol(flags,symbol,provider).
- PDF 4.11: SendOrders(context, params IDictionary<string,object>[] orders); sample side strings 1/2.
- PDF 3.2.4.7: OnOrderCheck is a Boolean-returning synchronous predicate with ref OrderData.
- PDF 5.5: per-source priority_bid and priority_offer keys.
- Reflected local enum: OrderSide.Buy=0, Sell=1; SubscriptionFlags ProviderOrders=1, BaseOrders=2, ProviderPrices=4, BasePrices=64, States=512.
- Decompiled SendOrders: allocates one UID; loops over orders, queues separate packets `{context,command:"order",uid,request:value}`. It does not convert side values and offers no atomicity.
- Decompiled GetTime: returns HighResolutionDateTime.Now (local clock). Bridge converts to UTC.
- Decompiled DLL also exposes SendPrice; not used because suitability for this Hub configuration is unverified.
- Reflected queue metrics: InPacketQueue and OutPacketQueue properties exist. OnLogon, OnLogout, OnError, OnLogError, OnLogException, OnJsonReceive and OnOrderCheck signatures were inspected directly.

Tests cannot resolve a documentation/wire disagreement without a matching sample and server evidence. Both trigger strategies and real order sends stay blocked.

SHA256 FXCAPI.dll: `B6034EE6F451E1F0AFE7E02648A06FF951ED8564CE2799E023163CA948762938`

SHA256 FXCAPI v1.4.pdf: `7E22F645A75AB52C7DD93F1905EB96E2769A0103ABE54AD0C05D6B6C7283E7E8`
