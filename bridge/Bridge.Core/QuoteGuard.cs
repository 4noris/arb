using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Generic;
namespace Bridge.Core
{
    public sealed class GuardResult { public bool Safe { get; set; } public string Reason { get; set; } public decimal Bid { get; set; } public decimal Ask { get; set; } }
    public sealed class QuoteGuard
    {
        readonly BridgeConfig c; Tick spot, future, hub; DateTime? cleanSince; readonly Queue<Tuple<DateTime, bool>> rejects = new Queue<Tuple<DateTime, bool>>();
        public QuoteGuard(BridgeConfig config) { c = config; }
        public void Tick(Tick t) { if (t.Provider == c.Spot.Provider && t.Symbol == c.Spot.Symbol) spot = t; else if (t.Provider == c.Future.Provider && t.Symbol == c.Future.Symbol) future = t; else if (t.Provider == "HUB" && t.Symbol == c.Symbol) hub = t; }
        public void Execution(DateTime time, bool rejected) { rejects.Enqueue(Tuple.Create(time, rejected)); }
        public decimal Price(int leg, Side side) { var t = leg == 0 ? spot : future; return t == null ? 0 : side == Side.Buy ? t.Ask : t.Bid; }
        public GuardResult Evaluate(DateTime now)
        {
            string reason = null;
            foreach (var t in new[] { spot, future, hub })
            {
                if (t == null) { reason = "Missing feed"; break; }
                if (!t.PriceConnected || !t.TradeConnected) { reason = "LP unhealthy"; break; }
                if (t.Bid <= 0 || t.Ask <= 0 || t.Time > now.AddMilliseconds(100) || (now - t.Time).TotalMilliseconds > c.MaxTickAgeMs) { reason = "Stale or invalid feed"; break; }
            }
            decimal bid = future?.Bid ?? 0, ask = spot?.Ask ?? 0;
            if (reason == null && bid >= ask - c.MinSpreadFloor) reason = "Crossed or locked quote";
            if (reason == null) { var basis = Math.Abs((future.Bid + future.Ask - spot.Bid - spot.Ask) / 2); if (basis < c.MinBasis || basis > c.MaxBasis) reason = "Basis outside band"; }
            if (reason == null && (Math.Abs(hub.Bid - bid) > c.HubTolerance || Math.Abs(hub.Ask - ask) > c.HubTolerance)) reason = "Hub quote mismatch";
            while (rejects.Count > 0 && (now - rejects.Peek().Item1).TotalSeconds > c.RejectWindowSeconds) rejects.Dequeue();
            int rejected = 0; foreach (var r in rejects) if (r.Item2) rejected++;
            if (reason == null && rejects.Count >= c.RejectMinimumSamples && (decimal)rejected / rejects.Count > c.MaxRejectRate) reason = "LP reject rate";
            if (reason != null) cleanSince = null; else if (!cleanSince.HasValue) cleanSince = now;
            if (reason == null && (now - cleanSince.Value).TotalMilliseconds < c.RecoveryHoldMs) reason = "Recovery hold";
            return new GuardResult { Safe = reason == null, Reason = reason ?? "Clean", Bid = bid, Ask = ask };
        }
    }
}