using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Generic;
using System.Threading.Tasks;
namespace Bridge.Core
{
    public enum Side { Buy, Sell }
    public enum ParentState { Received, Validated, LegsSent, BothFilled, OneFilled, BothFailed, Done, Unwinding, Unwound, UnwindFailed, Closing, Closed, CloseFailed }
    public sealed class ParentOrder { public string Id { get; set; } = Guid.NewGuid().ToString("N"); public string Account { get; set; } public Side Side { get; set; } public decimal Lots { get; set; } public decimal QuotedSpot { get; set; } public decimal QuotedFuture { get; set; } public string CloseOf { get; set; } public string Symbol { get; set; } public decimal? QuotedSynthetic { get; set; } }
    public sealed class LegOrder
    {
        public string Id { get; set; }
        public string ParentId { get; set; }
        public string Account { get; set; }
        public string Provider { get; set; }
        public string Symbol { get; set; }
        public Side Side { get; set; }
        public decimal Contracts { get; set; }
        public decimal OuncesPerContract { get; set; }
        public decimal ExpectedPrice { get; set; }
        public decimal MaxSlippage { get; set; }
        public bool Unwind { get; set; }
        public decimal Lots { get; set; }
        public decimal OuncesPerLot { get; set; }
        public decimal QuantityStep { get; set; }
        public string CloseOfChildId { get; set; }
    }
    // All events carry cumulative executed contracts, never an incremental fill delta.
    public sealed class LegEvent { public string Id { get; set; } public decimal FilledContracts { get; set; } public decimal AveragePrice { get; set; } public bool Terminal { get; set; } public bool Rejected { get; set; } }
    public sealed class Tick { public string Provider { get; set; } public string Symbol { get; set; } public decimal Bid { get; set; } public decimal Ask { get; set; } public DateTime Time { get; set; } public bool PriceConnected { get; set; } = true; public bool TradeConnected { get; set; } = true; }
    public interface IHubClient : IDisposable
    {
        bool IsSimulation { get; }
        bool Connected { get; }
        DateTime UtcNow { get; }
        int InPacketQueue { get; }
        int OutPacketQueue { get; }
        event Action<Tick> OnPrice; event Action<LegEvent> OnOrderEvent; event Action OnDisconnected; event Action<bool> OnEnabled;
        void SubscribePrices(); void SubscribeOrders(); void SubscribeVariable();
        Task SendLegOrders(IReadOnlyList<LegOrder> orders);
        Task SetVariable(string name, bool value); Task SetSymbolRuntimeSpread(string symbol, int? minSpread);
        Task ChangeState(string symbol, bool enabled); Task SendNotification(string message);
        // Completion means authoritative replay including final queryresult, not just request acknowledgement.
        Task<IReadOnlyList<LegEvent>> Reconcile(IReadOnlyList<LegOrder> orders);
    }
    public interface IOrderTrigger { event Action<ParentOrder> OnParent; void Start(); }
    public sealed class ParentRecord
    {
        public ParentOrder Order { get; set; }
        public ParentState State { get; set; }
        public string Reason { get; set; }
        public DateTime Updated { get; set; }
        public DateTime Deadline { get; set; }
        public List<ChildRecord> Children { get; set; } = new List<ChildRecord>(); public decimal MatchedOunces { get; set; }
        public decimal ComposedPrice { get; set; }
        public decimal MatchedLots { get; set; }
        public string ConfigHash { get; set; }
        public bool ClientConfirmed { get; set; }
        public bool RecoveryRequired { get; set; }
        public bool Terminal => State == ParentState.Done || State == ParentState.Unwound || State == ParentState.UnwindFailed || State == ParentState.BothFailed || State == ParentState.Closed || State == ParentState.CloseFailed;
    }
    public sealed class ChildRecord { public LegOrder Order { get; set; } public decimal Filled { get; set; } public decimal Price { get; set; } public bool Terminal { get; set; } public bool Rejected { get; set; } }
    public interface IJournal : IDisposable { bool TryInsert(ParentRecord parent); void Save(ParentRecord parent, string reason); IReadOnlyList<ParentRecord> Load(); }
    public static class Sizing
    {
        public static LegOrder[] Create(ParentOrder p, BridgeConfig c)
        {
            decimal ounces = p.Lots * c.LotOunces;
            if (ounces <= 0 || ounces > c.MaxOrderOunces) throw new InvalidOperationException("Order size outside limit");
            var sides = p.Side == Side.Buy ? c.BuyMapping : c.SellMapping;
            var result = new LegOrder[2];
            for (int i = 0; i < 2; i++)
            {
                var lp = i == 0 ? c.Spot : c.Future; var q = ounces / lp.OuncesPerContract;
                if (q * lp.OuncesPerContract != ounces || q % lp.QuantityStep != 0) throw new InvalidOperationException("Both legs must have identical exact ounce exposure");
                result[i] = new LegOrder { Id = p.Id + "-" + i, ParentId = p.Id, Account = p.Account, Provider = lp.Provider, Symbol = lp.Symbol, Side = sides[i], Contracts = q, OuncesPerContract = lp.OuncesPerContract, ExpectedPrice = i == 0 ? p.QuotedSpot : p.QuotedFuture, MaxSlippage = c.MaxSlippage };
            }
            return result;
        }
    }
}
