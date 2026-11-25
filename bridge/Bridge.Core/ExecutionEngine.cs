using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
namespace Bridge.Core
{
    public sealed class ExecutionEngine : IDisposable
    {
        readonly BridgeConfig c; readonly IHubClient hub; readonly IJournal journal; readonly SemaphoreSlim gate = new SemaphoreSlim(1, 1);
        readonly ConcurrentQueue<LegEvent> events = new ConcurrentQueue<LegEvent>(); readonly Dictionary<string, ParentRecord> parents = new Dictionary<string, ParentRecord>();
        readonly Dictionary<string, ParentRecord> childParents = new Dictionary<string, ParentRecord>(StringComparer.Ordinal);
        readonly Queue<DateTime> admissions = new Queue<DateTime>(); volatile bool enabled; volatile bool reconciled; volatile bool fatal; bool? publishedGuard; int queued;
        public QuoteGuard Guard { get; }
        public GuardResult GuardStatus { get; private set; } = new GuardResult { Reason = "Starting" };
        public long Accepted { get; private set; }
        public long GuardTrips { get; private set; }
        public long Unwinds { get; private set; }
        public long ExecutionReports { get; private set; }
        public long DuplicateReports { get; private set; }
        public long ConflictingReports { get; private set; }
        public int PendingReports => Volatile.Read(ref queued);
        public string AdmissionReason => !reconciled ? "Reconciliation required" : !hub.Connected ? "Disconnected" : fatal ? "Incident latched" : !enabled ? "Kill variable disabled" : File.Exists(c.KillFile) ? "Kill file present" : !TradingWindow ? "Outside trading hours or roll window" : GuardStatus.Reason;
        bool TradingWindow => hub.UtcNow.DayOfWeek != DayOfWeek.Saturday && hub.UtcNow.DayOfWeek != DayOfWeek.Sunday && hub.UtcNow.TimeOfDay >= TimeSpan.Parse(c.TradingStartUtc) && hub.UtcNow.TimeOfDay < TimeSpan.Parse(c.TradingEndUtc) && !(c.RollStartUtc.HasValue && hub.UtcNow >= c.RollStartUtc && hub.UtcNow <= c.RollEndUtc);
        public bool Ready => reconciled && hub.Connected && enabled && !fatal && !File.Exists(c.KillFile) && TradingWindow && GuardStatus.Safe;
        public Action<string, string> Audit { get; set; } = (id, message) => { };
        public ExecutionEngine(BridgeConfig config, IHubClient client, IJournal store) { c = config; hub = client; journal = store; Guard = new QuoteGuard(c); foreach (var p in store.Load())  { parents.Add(p.Order.Id, p); foreach (var child in p.Children) childParents.Add(child.Order.Id, p); } hub.OnOrderEvent += Enqueue; hub.OnPrice += ReceiveTick; hub.OnDisconnected += Disconnect; hub.OnEnabled += SetEnabled; }
        void Enqueue(LegEvent e) { if (Interlocked.Increment(ref queued) > 100000) { Interlocked.Decrement(ref queued); fatal = true; return; } events.Enqueue(e); }
        void ReceiveTick(Tick t) { lock (Guard) Guard.Tick(t); }
        void Disconnect() { enabled = false; reconciled = false; publishedGuard = null; }
        void SetEnabled(bool value) { enabled = value; }
        public async Task Start()
        {
            await gate.WaitAsync(); try
            {
                enabled = false; reconciled = false;
                if (!hub.Connected) return;
                hub.SubscribePrices(); hub.SubscribeOrders(); hub.SubscribeVariable();
                // Keep remote admission off during authoritative replay. Reconnect never overrides an operator kill.
                await hub.SetVariable("user.XAUFUT.Enabled", false);
                var outstanding = parents.Values.SelectMany(p => p.Children).Select(x => x.Order).ToArray();
                var replay = await hub.Reconcile(outstanding);
                foreach (var e in replay) Apply(e);
                // Unknown/incomplete original legs are never resubmitted. Resolve exposure or keep admission blocked.
                foreach (var p in parents.Values.Where(p => !p.Terminal)) { p.Deadline = hub.UtcNow; Save(p, p.State, "Startup reconciliation; original sends will not be retried"); }
                if (parents.Values.Any(p => p.State == ParentState.UnwindFailed || p.Children.Any(x => !x.Terminal))) fatal = true;
                reconciled = true;
            }
            finally { gate.Release(); }
        }
        public async Task<bool> Submit(ParentOrder order)
        {
            await gate.WaitAsync(); try
            {
                if (order == null || string.IsNullOrWhiteSpace(order.Id) || string.IsNullOrWhiteSpace(order.Account)) throw new ArgumentException("Parent id and account required");
                if (parents.ContainsKey(order.Id)) return false;
                var p = new ParentRecord { Order = order, State = ParentState.Received, Updated = hub.UtcNow };
                if (!journal.TryInsert(p)) return false; parents.Add(order.Id, p);
                try
                {
                    UpdateGuard(); if (!Ready) throw new InvalidOperationException("Admission blocked: " + AdmissionReason);
                    var now = hub.UtcNow; var tod = now.TimeOfDay;
                    if (now.DayOfWeek == DayOfWeek.Saturday || now.DayOfWeek == DayOfWeek.Sunday || tod < TimeSpan.Parse(c.TradingStartUtc) || tod >= TimeSpan.Parse(c.TradingEndUtc)) throw new InvalidOperationException("Outside UTC trading hours");
                    if (c.RollStartUtc.HasValue && now >= c.RollStartUtc && now <= c.RollEndUtc) throw new InvalidOperationException("Futures roll window");
                    while (admissions.Count > 0 && (now - admissions.Peek()).TotalMinutes >= 1) admissions.Dequeue();
                    if (admissions.Count >= c.MaxOrdersPerMinute) throw new InvalidOperationException("Order rate limit");
                    decimal open = parents.Values.Where(x => x.State != ParentState.BothFailed).Sum(Exposure);
                    if (open + order.Lots * c.LotOunces > c.MaxOpenOunces) throw new InvalidOperationException("Open basis limit");
                    decimal accountLimit; if (c.AccountMaxOunces.TryGetValue(order.Account, out accountLimit) && parents.Values.Where(x => x.Order.Account == order.Account).Sum(Exposure) + order.Lots * c.LotOunces > accountLimit) throw new InvalidOperationException("Account limit");
                    var legs = Sizing.Create(order, c);
                    for (int i = 0; i < 2; i++) { decimal price; lock (Guard) price = Guard.Price(i, legs[i].Side); if (legs[i].ExpectedPrice <= 0 || Math.Abs(price - legs[i].ExpectedPrice) > c.MaxPriceDeviation) throw new InvalidOperationException("Client quote deviation"); }
                    p.Children.AddRange(legs.Select(l => new ChildRecord { Order = l })); foreach (var leg in legs) childParents.Add(leg.Id, p); Save(p, ParentState.Validated, "Sizing and risk checks passed");
                    p.Deadline = now.AddMilliseconds(c.TimeoutMs); Save(p, ParentState.LegsSent, "Write ahead: both leg intents"); admissions.Enqueue(now); Accepted++;
                    Audit(p.Order.Id, "Send intents: " + Newtonsoft.Json.JsonConvert.SerializeObject(legs));
                    try { await hub.SendLegOrders(legs); } catch (Exception ex) { fatal = true; Save(p, ParentState.LegsSent, "Send outcome uncertain: " + ex.GetType().Name); await Alert(p, "Send uncertain; reconcile and monitor late fills"); }
                    return true;
                }
                catch (InvalidOperationException ex) { Save(p, ParentState.BothFailed, ex.Message); return false; }
            }
            finally { gate.Release(); }
        }
        decimal Exposure(ParentRecord p) { if (p.State == ParentState.Received || p.State == ParentState.BothFailed) return 0; if (p.State == ParentState.Done) return p.MatchedOunces; if (p.State == ParentState.Unwound) return p.MatchedOunces; return p.Order.Lots * c.LotOunces; }
        public async Task Pump()
        {
            await gate.WaitAsync(); try
            {
                LegEvent e; while (events.TryDequeue(out e)) { Interlocked.Decrement(ref queued); Apply(e); }
                UpdateGuard();
                bool safe = Ready;
                if (publishedGuard != safe && hub.Connected)
                {
                    publishedGuard = safe; try
                    {
                        if (!safe) { GuardTrips++; await hub.SetVariable("user.XAUFUT.Enabled", false); await hub.ChangeState(c.Symbol, false); await hub.SetSymbolRuntimeSpread(c.Symbol, int.MaxValue / 4); await hub.SendNotification("XAUFUT blocked: " + AdmissionReason); }
                        // Admission recovery does not write Enabled=true. Operators must explicitly arm after reconnect.
                        else { await hub.SetSymbolRuntimeSpread(c.Symbol, null); await hub.ChangeState(c.Symbol, true); }
                    }
                    catch { publishedGuard = null; fatal = true; }
                }
                foreach (var p in parents.Values.ToArray()) await Resolve(p);
            }
            finally { gate.Release(); }
        }
        void UpdateGuard() { lock (Guard) GuardStatus = Guard.Evaluate(hub.UtcNow); }
        void Apply(LegEvent e)
        {
            ExecutionReports++;
            ParentRecord p; if (e == null || string.IsNullOrWhiteSpace(e.Id) || !childParents.TryGetValue(e.Id, out p)) { fatal = true; Audit("unknown", "Unmatched execution event; admission stopped"); return; }
            var child = p.Children.First(x => x.Order.Id == e.Id);
            if (e.FilledContracts < child.Filled) return; // out-of-order cumulative event
            if (e.FilledContracts < 0 || e.FilledContracts > child.Order.Contracts || (e.FilledContracts > 0 && e.AveragePrice <= 0)) { fatal = true; Save(p, ParentState.UnwindFailed, "Invalid execution report; manual reconcile required"); return; }
            if (e.FilledContracts == child.Filled && child.Terminal)
            {
                if (e.AveragePrice != child.Price || e.Rejected != child.Rejected)
                {
                    ConflictingReports++; fatal = true; Save(p, ParentState.UnwindFailed, "Conflicting terminal report; authoritative reconciliation required");
                }
                else DuplicateReports++;
                return;
            }
            if (e.FilledContracts == child.Filled && e.AveragePrice == child.Price && !e.Terminal && !e.Rejected) return;
            bool firstTerminal = !child.Terminal && e.Terminal;
            child.Filled = e.FilledContracts; child.Price = e.AveragePrice; child.Terminal |= e.Terminal; child.Rejected |= e.Rejected;
            if (firstTerminal) { lock (Guard) Guard.Execution(hub.UtcNow, e.Rejected); }
            if (e.FilledContracts > 0 && Math.Abs(e.AveragePrice - child.Order.ExpectedPrice) > c.MaxSlippage && !child.Order.Unwind) { fatal = true; p.MatchedOunces = 0; Save(p, ParentState.Unwinding, "Slippage breach; flatten both legs"); }
            Save(p, p.State, "Cumulative execution " + e.Id);
        }
        async Task Resolve(ParentRecord p)
        {
            var legs = p.Children.Where(x => !x.Order.Unwind).ToArray(); if (legs.Length != 2) return;
            if (p.State == ParentState.BothFailed && legs.All(x => x.Filled == 0)) return;
            if (p.State == ParentState.UnwindFailed) { return; } // incident remains latched even when late events arrive
            bool unwinding = p.State == ParentState.Unwinding || p.State == ParentState.Unwound;
            if (!unwinding && p.State != ParentState.Done)
            {
                bool complete = legs.All(x => x.Terminal); if (!complete && hub.UtcNow < p.Deadline && !legs.Any(x => x.Rejected)) return;
                if (!complete) { fatal = true; await Alert(p, "Original leg outcome uncertain; admission latched off until reconciliation"); }
                decimal a = legs[0].Filled * legs[0].Order.OuncesPerContract, b = legs[1].Filled * legs[1].Order.OuncesPerContract;
                p.MatchedOunces = Math.Min(a, b);
                bool full = legs.All(x => x.Filled == x.Order.Contracts && x.Terminal && !x.Rejected);
                if (full) { Save(p, ParentState.BothFilled, "Both filled"); p.ComposedPrice = Compose(p); Save(p, ParentState.Done, "Matched basis execution"); return; }
                Save(p, a == 0 && b == 0 ? ParentState.BothFailed : ParentState.OneFilled, "Incomplete legs; original orders remain monitored");
                if (a == 0 && b == 0) return;
                Save(p, ParentState.Unwinding, "Flatten unmatched ounces"); await Alert(p, "Incomplete execution; unwinding unmatched exposure");
            }
            // Even terminal parents remain monitored. A late original fill reopens recovery.
            if (p.State == ParentState.BothFailed) { if (legs.All(x => x.Filled == 0)) return; p.MatchedOunces = 0; Save(p, ParentState.Unwinding, "Late fill after failure"); }
            bool any = false;
            for (int i = 0; i < 2; i++)
            {
                var origin = legs[i]; var recovery = p.Children.Where(x => x.Order.Unwind && x.Order.Provider == origin.Order.Provider).ToArray();
                decimal excess = origin.Filled * origin.Order.OuncesPerContract - recovery.Sum(x => x.Filled * x.Order.OuncesPerContract) - p.MatchedOunces;
                if (excess < 0) { fatal = true; Save(p, ParentState.UnwindFailed, "Over-unwind; manual reconcile required"); await Alert(p, "Over-unwind detected"); return; }
                if (excess == 0) continue; any = true;
                if (p.State != ParentState.Unwinding) { Save(p, ParentState.Unwinding, "Late unmatched fill"); await Alert(p, "Late fill; starting recovery"); }
                if (recovery.Any(x => !x.Terminal))
                {
                    if (hub.UtcNow >= p.Deadline) { fatal = true; Save(p, ParentState.UnwindFailed, "Unwind outcome uncertain; no blind retry"); await Alert(p, "Unwind timeout; manual reconciliation required"); }
                    continue;
                }
                if (recovery.Length >= c.UnwindRetries) { fatal = true; Save(p, ParentState.UnwindFailed, "Unwind retries exhausted"); await Alert(p, "Unwind failed; kill switch latched"); return; }
                decimal q = excess / origin.Order.OuncesPerContract; var lp = i == 0 ? c.Spot : c.Future;
                if (q % lp.QuantityStep != 0) { fatal = true; Save(p, ParentState.UnwindFailed, "Residual below LP quantity step"); await Alert(p, "Untradeable residual; manual intervention"); return; }
                var leg = new LegOrder { Id = origin.Order.Id + "-U" + recovery.Length, ParentId = p.Order.Id, Account = p.Order.Account, Provider = origin.Order.Provider, Symbol = origin.Order.Symbol, Side = origin.Order.Side == Side.Buy ? Side.Sell : Side.Buy, Contracts = q, OuncesPerContract = origin.Order.OuncesPerContract, Unwind = true, ExpectedPrice = origin.Price, MaxSlippage = c.MaxSlippage };
                p.Children.Add(new ChildRecord { Order = leg }); childParents.Add(leg.Id, p); p.Deadline = hub.UtcNow.AddMilliseconds(c.TimeoutMs); Save(p, ParentState.Unwinding, "Write ahead: unwind intent " + leg.Id); Unwinds++;
                try { await hub.SendLegOrders(new[] { leg }); } catch { fatal = true; Save(p, ParentState.UnwindFailed, "Unwind send uncertain"); await Alert(p, "Unwind send uncertain; manual reconcile"); }
            }
            if (!any && p.State == ParentState.Unwinding) { p.ComposedPrice = Compose(p); Save(p, ParentState.Unwound, "All currently known unmatched exposure flattened; late fills remain monitored"); }
        }
        decimal Compose(ParentRecord p) { var legs = p.Children.Where(x => !x.Order.Unwind).ToArray(); return p.MatchedOunces == 0 ? 0 : legs[1].Price - legs[0].Price; }
        void Save(ParentRecord p, ParentState state, string reason) { p.State = state; p.Reason = reason; p.Updated = hub.UtcNow; journal.Save(p, reason); Audit(p.Order.Id, state + ": " + reason); }
        async Task Alert(ParentRecord p, string message) { Audit(p.Order.Id, message); try { await hub.SendNotification(p.Order.Id + ": " + message); if (fatal) await hub.SetVariable("user.XAUFUT.Enabled", false); } catch { fatal = true; } }
        public async Task<ParentRecord[]> Snapshot() { await gate.WaitAsync(); try { return Newtonsoft.Json.JsonConvert.DeserializeObject<ParentRecord[]>(Newtonsoft.Json.JsonConvert.SerializeObject(parents.Values.ToArray())); } finally { gate.Release(); } }
        public void Dispose() { hub.OnOrderEvent -= Enqueue; hub.OnPrice -= ReceiveTick; hub.OnDisconnected -= Disconnect; hub.OnEnabled -= SetEnabled; gate.Dispose(); }
    }
}
