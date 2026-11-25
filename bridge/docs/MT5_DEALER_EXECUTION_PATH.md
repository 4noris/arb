# App-owned execution via MT5 dealer intake

Installed SDK evidence: MT5Manager/_core.pyi and built-in method documentation inspected 2026-11-20. ManagerAPI exposes DealerStart(), DealerGet(), DealerLock(request_id), DealerAnswer(answer), DealerStop(). MTRequest exposes ID, Login, Symbol, Type, Volume/VolumeExt and Position. MTConfirm exposes ID, Retcode, Price, Volume/VolumeExt, OrderID and DealID.

This establishes available method signatures, not permission, exclusive routing, lease semantics, cancellation behavior or end-to-end certification. No DealerStart/Get/Lock/Answer or trade submission was called during inspection.

Proposed path: client MT5 request -> server dealer routing restricted to XAUFUT and eligible account -> dedicated dealer owner -> durable paired LP execution -> normalized authoritative fills -> MTConfirm -> DealerAnswer. Price publishing remains on its existing independent worker. The browser configures and monitors; it must not become the durable execution owner.

Before wiring live dispatch, verify account dealer rights and server routing isolate XAUFUT, request locking/expiry/requeue semantics, partial confirmation and close behavior. Verify raw FxCubic provider-order schemas and final QueryData replay correlation. Journal parent/child numeric IDs, dispatch uncertainty, recovery and confirmation intents before any irreversible operation. A server acceptance acknowledgement is not a leg fill. Do not start this route against unrestricted dealer queues.

The running application's quote readiness now treats its own synthetic composition as the pricing source. A separate Hub-generated XAUFUT quote is optional; if present and mismatching, admission remains blocked. Freshness, uncrossed checks and the unimplemented live-execution blocker remain. No live trade mode was enabled by this change.

Read-only live inspection using ManagerCurrent().Right(...) returned 1 for RIGHT_TRADES_DEALER, RIGHT_CFG_REQUESTS and RIGHT_TRADES_READ on the configured Manager login. No rights were changed and no dealer queue was started or locked. Exclusive request routing and completion semantics still require staging verification. The deployed readiness check now reports only Verified live execution and reconciliation as a blocker when current source quotes and saved account policies are ready. Seventy-two Python tests pass.
