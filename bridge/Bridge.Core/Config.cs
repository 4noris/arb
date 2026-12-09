using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Generic;
using System.IO;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;
namespace Bridge.Core
{
    public sealed class LpConfig { public string Provider { get; set; } public string Symbol { get; set; } public decimal OuncesPerContract { get; set; } = 1; public decimal QuantityStep { get; set; } = 1; public decimal OuncesPerLot { get; set; } = 100; public decimal MinimumLots { get; set; } = 0.01m; public decimal MaximumLots { get; set; } = 100; public decimal LotStep { get; set; } = 0.01m; public string Currency { get; set; } = "USD"; }
    public enum ExecutionMode { EqualExposure, ReplicatedLots }
    public sealed class ReplicatedPricingConfig
    {
        public decimal Offset { get; set; } = 10000;
        public decimal SpotPriceScale { get; set; } = 1;
        public decimal FuturePriceScale { get; set; } = 1;
        public decimal BidMarkup { get; set; }
        public decimal AskMarkup { get; set; }
        public decimal TickSize { get; set; } = 0.01m;
        public int MaxQuoteSkewMs { get; set; } = 100;
    }
    public sealed class BridgeConfig
    {
        public bool Live { get; set; }
        public ExecutionMode ExecutionMode { get; set; } = ExecutionMode.EqualExposure;
        public ReplicatedPricingConfig Pricing { get; set; } = new ReplicatedPricingConfig();
        public decimal ClientMinimumLots { get; set; } = 0.01m;
        public decimal ClientLotStep { get; set; } = 0.01m;
        public bool AllowUnequalLotExposure { get; set; }
        public decimal MaxGrossOunces { get; set; } = 20000;
        public decimal MaxNetOunces { get; set; } = 10000;
        public int MaxTrackedParents { get; set; } = 10000;
        public string Symbol { get; set; } = "XAUFUT";
        public string Host { get; set; } = ""; public int Port { get; set; }
        public string UsernameEnvironment { get; set; } = "FXC_USERNAME"; public string PasswordEnvironment { get; set; } = "FXC_PASSWORD";
        public LpConfig Spot { get; set; } = new LpConfig { Provider = "LP1", Symbol = "XAUUSD" }; public LpConfig Future { get; set; } = new LpConfig { Provider = "LP2", Symbol = "XAUUSD_FUT" };
        public string NextFutureSymbol { get; set; } = ""; public DateTime? RollStartUtc { get; set; }
        public DateTime? RollEndUtc { get; set; }
        public Side[] BuyMapping { get; set; } = { Side.Buy, Side.Sell }; public Side[] SellMapping { get; set; } = { Side.Sell, Side.Buy };
        public decimal LotOunces { get; set; } = 100; public decimal MaxOrderOunces { get; set; } = 1000; public decimal MaxOpenOunces { get; set; } = 10000; public int MaxOrdersPerMinute { get; set; } = 60;
        public Dictionary<string, decimal> AccountMaxOunces { get; set; } = new Dictionary<string, decimal>();
        public int TimeoutMs { get; set; } = 1000; public int UnwindRetries { get; set; } = 3; public decimal MaxSlippage { get; set; } = 1; public decimal MaxPriceDeviation { get; set; } = 1;
        public int MaxTickAgeMs { get; set; } = 2000; public int RecoveryHoldMs { get; set; } = 5000; public decimal MinSpreadFloor { get; set; } = 0.01m; public decimal MinBasis { get; set; } = 0; public decimal MaxBasis { get; set; } = 100; public decimal HubTolerance { get; set; } = 0.01m;
        public int RejectWindowSeconds { get; set; } = 60; public int RejectMinimumSamples { get; set; } = 10; public decimal MaxRejectRate { get; set; } = 0.1m;
        public string DbPath { get; set; } = "runtime/bridge.db"; public string LogPath { get; set; } = "runtime/log-.json"; public string KillFile { get; set; } = "runtime/STOP";
        public string HealthPrefix { get; set; } = "http://127.0.0.1:8092/";
        public string TradingStartUtc { get; set; } = "00:00"; public string TradingEndUtc { get; set; } = "23:00";
        public string Trigger { get; set; } = "OrderStream";
        public void Validate()
        {
            if (!Enum.IsDefined(typeof(ExecutionMode), ExecutionMode)) throw new InvalidOperationException("Unknown execution mode");
            if (ExecutionMode == ExecutionMode.EqualExposure && Symbol != "XAUFUT") throw new InvalidOperationException("Only XAUFUT is supported in legacy mode");
            if (string.IsNullOrWhiteSpace(Symbol) || Symbol.Length>100 || Symbol.IndexOfAny(new[]{'\r','\n','\0'})>=0) throw new InvalidOperationException("Invalid synthetic name");
            if (Spot == null || Future == null || string.IsNullOrWhiteSpace(Spot.Provider) || string.IsNullOrWhiteSpace(Future.Provider) || string.IsNullOrWhiteSpace(Spot.Symbol) || string.IsNullOrWhiteSpace(Future.Symbol) || Spot.Provider == Future.Provider) throw new InvalidOperationException("Two explicit distinct LPs and symbols required");
            if (Spot.OuncesPerContract <= 0 || Future.OuncesPerContract <= 0 || Spot.QuantityStep <= 0 || Future.QuantityStep <= 0 || LotOunces <= 0 || MaxOrderOunces <= 0 || MaxOpenOunces < MaxOrderOunces || MaxOrdersPerMinute <= 0) throw new InvalidOperationException("Invalid sizing/risk settings");
            if (BuyMapping == null || SellMapping == null || BuyMapping.Length != 2 || SellMapping.Length != 2 || BuyMapping[0] == BuyMapping[1] || SellMapping[0] == SellMapping[1]) throw new InvalidOperationException("Each mapping requires two opposing sides");
            foreach (var side in BuyMapping) if (!Enum.IsDefined(typeof(Side), side)) throw new InvalidOperationException("Invalid BUY mapping");
            foreach (var side in SellMapping) if (!Enum.IsDefined(typeof(Side), side)) throw new InvalidOperationException("Invalid SELL mapping");
            if (TimeoutMs <= 0 || UnwindRetries < 1 || MaxTickAgeMs <= 0 || RecoveryHoldMs < 0 || MinSpreadFloor < 0 || MinBasis < 0 || MaxBasis < MinBasis || HubTolerance < 0 || MaxSlippage < 0 || MaxPriceDeviation < 0 || RejectWindowSeconds <= 0 || RejectMinimumSamples <= 0 || MaxRejectRate < 0 || MaxRejectRate > 1) throw new InvalidOperationException("Invalid timeout/guard settings");
            TimeSpan start, end; if (!TimeSpan.TryParse(TradingStartUtc, out start) || !TimeSpan.TryParse(TradingEndUtc, out end) || start < TimeSpan.Zero || end > TimeSpan.FromDays(1) || start >= end) throw new InvalidOperationException("Trading hours require increasing UTC times");
            if (RollStartUtc.HasValue != RollEndUtc.HasValue || (RollStartUtc.HasValue && RollStartUtc >= RollEndUtc)) throw new InvalidOperationException("Roll window requires start < end");
            if (Trigger != "OrderStream" && Trigger != "RuleCheck") throw new InvalidOperationException("Unknown trigger");
            if (string.IsNullOrWhiteSpace(DbPath) || string.IsNullOrWhiteSpace(LogPath) || string.IsNullOrWhiteSpace(KillFile) || !HealthPrefix.StartsWith("http://127.0.0.1:", StringComparison.Ordinal) || !HealthPrefix.EndsWith("/")) throw new InvalidOperationException("Paths and loopback health prefix required");
            foreach (var a in AccountMaxOunces) if (a.Value <= 0) throw new InvalidOperationException("Account limits must be positive");
            if (ExecutionMode == ExecutionMode.ReplicatedLots)
            {
                if (Live) throw new NotSupportedException("Replicated live execution remains blocked pending verified FxCubic ownership and completion");
                if (BuyMapping[0]!=Side.Buy || BuyMapping[1]!=Side.Sell || SellMapping[0]!=Side.Sell || SellMapping[1]!=Side.Buy) throw new InvalidOperationException("Replication requires BUY => spot BUY/future SELL and the inverse SELL mapping");
                foreach (var lp in new[]{Spot,Future}) if (lp.OuncesPerLot<=0 || lp.MinimumLots<=0 || lp.MaximumLots<lp.MinimumLots || lp.LotStep<=0 || lp.MinimumLots%lp.LotStep!=0) throw new InvalidOperationException("Invalid LP lot/contract specification");
                if (Spot.Currency!=Future.Currency || string.IsNullOrWhiteSpace(Spot.Currency)) throw new InvalidOperationException("Different currencies require a verified FX adapter");
                if (!AllowUnequalLotExposure && Spot.OuncesPerLot!=Future.OuncesPerLot) throw new InvalidOperationException("Equal lots have unequal physical exposure; explicit risk opt-in required");
                if (ClientMinimumLots<=0 || ClientLotStep<=0 || ClientMinimumLots%ClientLotStep!=0 || MaxGrossOunces<=0 || MaxNetOunces<=0 || MaxTrackedParents<1) throw new InvalidOperationException("Invalid replicated client/risk limits");
                if (Pricing==null || Pricing.Offset<0 || Pricing.SpotPriceScale<=0 || Pricing.FuturePriceScale<=0 || Pricing.TickSize<=0 || Pricing.BidMarkup<0 || Pricing.AskMarkup<0 || Pricing.MaxQuoteSkewMs<0) throw new InvalidOperationException("Invalid replicated pricing");
            }
        }
        public static BridgeConfig Load(string path) { var c = JsonConvert.DeserializeObject<BridgeConfig>(File.ReadAllText(path), new StringEnumConverter()); if (c == null) throw new InvalidOperationException("Empty configuration"); c.Validate(); return c; }
    }
}
