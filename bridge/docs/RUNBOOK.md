# XAUFUT operations runbook

This build supports offline paper/dry-run only. Live operational steps below describe required controls and staging preparation, not an available production execution adapter.

## Guard or kill trip

1. Check `/health`, JSON logs and `parents`/`transitions` in the configured SQLite database using a read-only connection. Check the mode; artificial quotes are not market data.
2. Create the configured STOP file. This blocks new parents; leave the process running to monitor in-flight orders.
3. Check both source quotes, source timestamps, LP price/trade connectivity, mismatch, basis, roll window, hours, rate/size limits, remote variable and any incident latch. A normal positive futures basis may make the requested quote crossed; do not relax the guard merely to resume trading.
4. Fix the cause. Removing the file allows automatic recovery after clean hold only if no incident is latched and the engine is otherwise armed. A reconnect is disabled by default. Real remote variable acknowledgment/re-arming is unavailable until the adapter is certified.

## Stuck leg or late fill

1. Block admissions immediately. Locate parent ID, all original/recovery child IDs and durable intents in the journal; match them to LP/Hub records.
2. A timeout is unknown, not canceled. Do not resend an original or repeat an uncertain unwind. Reconcile final cumulative fills and working order status. Keep the event stream running for late fills.
3. Matched ounces can remain as an intentional basis position; excess ounces require the opposite side on the **same provider and symbol**. The engine journals each recovery intent first. Definite recovery rejects may retry; unknown recovery outcomes latch UnwindFailed and alert.
4. For UnwindFailed, a qualified operator must inspect working orders and actual LP positions before any manual order. Cancel only when cancellation semantics are certified. Flatten the confirmed remaining excess and verify both providers afterward. Record external ticket IDs and evidence in the incident record. No manual live execution command is implemented here.
5. Never edit journal rows or delete the database to bypass a latch. Restart loads all parents and cannot resend original child IDs. Reconciliation of an unresolved child or UnwindFailed parent keeps admission blocked; resolving those incidents requires a future audited repair/reconcile workflow.

## Futures roll

1. Set the file kill switch ahead of the configured inclusive UTC roll window; the engine also blocks admission during that window.
2. Verify all original/late/recovery orders and both LP positions. Settle or deliberately transfer basis positions under an approved trading procedure; no position transfer is inferred.
3. Back up the bridge settings and Hub XAUFUT configuration. Confirm `nextFutureSymbol`, its contract size, step and exact ounce compatibility with LP1.
4. While admission remains blocked, change `future.symbol` to the verified next symbol, update the Hub's LP2 source through the reviewed config tool, and restart the paper/read-only inspection environment to obtain new subscriptions. Use absolute paths for service settings.
5. Verify next-contract quotes and state, source provenance, guard behavior and roll-end time before removing the file kill. There is no scheduled contract switch or manual live roll CLI yet; scheduled windows only block admissions.

## Disconnect/restart/shutdown

Reconnect backoff and re-subscription exist in the read-only adapter. The core requires authoritative startup replay before admission and never re-sends original legs. A production implementation must wait for final queryresult and watermark; the live adapter refuses to pretend this is complete. Host shutdown logs unresolved parents. During an incident prefer blocking admissions while keeping monitoring running over terminating the process.

## Backup and inspect

Use SQLite online backup or a consistent snapshot including WAL/SHM; do not copy only a live `.db` file. Journals contain account IDs, so restrict filesystem access and retention. Never store passwords in journal/logs. SQL examples for a read-only SQLite client:

```sql
SELECT id,json FROM parents;
SELECT seq,parent_id,stamp,state,reason FROM transitions ORDER BY seq DESC LIMIT 100;
```

A recovered database from an older backup cannot by itself prove that later orders were never sent. Reconcile with authoritative provider/Hub order state before any future live admission.
