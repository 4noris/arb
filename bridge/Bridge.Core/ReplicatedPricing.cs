using System;
using System.Collections.Generic;
namespace Bridge.Core
{
    // Prices represent spot-minus-future replicated exposure, not an outright
    // gold price. Offset makes the displayed instrument positive without PnL.
    public sealed class ReplicatedQuote
    {
        public bool Safe { get; set; }
        public string Reason { get; set; }
        public decimal Bid { get; set; }
        public decimal Ask { get; set; }
        public Tick Spot { get; set; }
        public Tick Future { get; set; }
    }
    public sealed class ReplicatedPricing
    {
        readonly BridgeConfig c; readonly object gate=new object();
        readonly Dictionary<string,Tick> ticks=new Dictionary<string,Tick>();
        public ReplicatedPricing(BridgeConfig config) { c=config; }
        static string Key(string provider,string symbol) => provider+"\0"+symbol;
        public void Tick(Tick tick)
        {
            if(tick==null) return;
            bool needed=(tick.Provider==c.Spot.Provider && tick.Symbol==c.Spot.Symbol)||(tick.Provider==c.Future.Provider && tick.Symbol==c.Future.Symbol);
            if(!needed) return;
            lock(gate)
            {
                var key=Key(tick.Provider,tick.Symbol);Tick old;
                if(ticks.TryGetValue(key,out old) && tick.Time<old.Time) return;
                ticks[key]=new Tick {Provider=tick.Provider,Symbol=tick.Symbol,Bid=tick.Bid,Ask=tick.Ask,Time=tick.Time,PriceConnected=tick.PriceConnected,TradeConnected=tick.TradeConnected};
            }
        }
        public ReplicatedQuote Snapshot(DateTime now)
        {
            if(now.Kind!=DateTimeKind.Utc) return Block("Unverified pricing clock");
            lock(gate)
            {
                try {
                Tick spot,future;
                if(!ticks.TryGetValue(Key(c.Spot.Provider,c.Spot.Symbol),out spot)||!ticks.TryGetValue(Key(c.Future.Provider,c.Future.Symbol),out future)) return Block("Missing LP quote");
                foreach(var t in new[]{spot,future})
                {
                    if(!t.PriceConnected||!t.TradeConnected) return Block("LP price/trade connection unavailable");
                    if(t.Bid<=0||t.Ask<t.Bid) return Block("Invalid or crossed LP quote");
                    if(t.Time.Kind!=DateTimeKind.Utc || t.Time>now.AddMilliseconds(100)||(now-t.Time).TotalMilliseconds>c.MaxTickAgeMs) return Block("Stale or unverified LP timestamp");
                }
                if(Math.Abs((spot.Time-future.Time).TotalMilliseconds)>c.Pricing.MaxQuoteSkewMs) return Block("LP quote skew exceeds limit");
                decimal basis=Math.Abs(((spot.Bid+spot.Ask)*c.Pricing.SpotPriceScale-(future.Bid+future.Ask)*c.Pricing.FuturePriceScale)/2);
                if(basis<c.MinBasis||basis>c.MaxBasis) return Block("Spot/futures basis outside configured band");
                decimal a=c.Spot.OuncesPerLot/c.LotOunces*c.Pricing.SpotPriceScale;
                decimal b=c.Future.OuncesPerLot/c.LotOunces*c.Pricing.FuturePriceScale;
                decimal bid=c.Pricing.Offset+a*spot.Bid-b*future.Ask-c.Pricing.BidMarkup;
                decimal ask=c.Pricing.Offset+a*spot.Ask-b*future.Bid+c.Pricing.AskMarkup;
                bid=decimal.Floor(bid/c.Pricing.TickSize)*c.Pricing.TickSize;
                ask=decimal.Ceiling(ask/c.Pricing.TickSize)*c.Pricing.TickSize;
                if(bid<=0||ask<=bid||ask-bid<c.MinSpreadFloor) return Block("Synthetic quote is nonpositive, crossed or below spread floor");
                return new ReplicatedQuote {Safe=true,Reason="Executable simulated quote",Bid=bid,Ask=ask,Spot=spot,Future=future};
                } catch(ArithmeticException) {return Block("Synthetic arithmetic exceeds supported precision/range");}
            }
        }
        public Tick Leg(string provider,string symbol,DateTime now)
        {
            lock(gate)
            {
                Tick tick;
                if(!ticks.TryGetValue(Key(provider,symbol),out tick)||!tick.TradeConnected||!tick.PriceConnected||tick.Bid<=0||tick.Ask<tick.Bid||tick.Time.Kind!=DateTimeKind.Utc||tick.Time>now.AddMilliseconds(100)||(now-tick.Time).TotalMilliseconds>c.MaxTickAgeMs)
                    throw new InvalidOperationException("Recovery LP quote unavailable or stale");
                return tick;
            }
        }
        static ReplicatedQuote Block(string reason) => new ReplicatedQuote {Reason=reason};
        public decimal Compose(decimal spot,decimal future,Side side) => c.Pricing.Offset+c.Spot.OuncesPerLot/c.LotOunces*c.Pricing.SpotPriceScale*spot-c.Future.OuncesPerLot/c.LotOunces*c.Pricing.FuturePriceScale*future+(side==Side.Buy?c.Pricing.AskMarkup:-c.Pricing.BidMarkup);
    }
    public static class ReplicationSizing
    {
        public static LegOrder[] Create(ParentOrder parent,BridgeConfig c,ReplicatedQuote quote)
        {
            if(parent.Lots<c.ClientMinimumLots||parent.Lots%c.ClientLotStep!=0 || parent.Lots>c.MaxOrderOunces/c.LotOunces) throw new InvalidOperationException("Invalid client lot minimum, step or maximum");
            var rows=new LegOrder[2];var lps=new[]{c.Spot,c.Future};var sides=parent.Side==Side.Buy?c.BuyMapping:c.SellMapping;
            for(int i=0;i<2;i++)
            {
                var lp=lps[i];decimal contracts=parent.Lots*lp.OuncesPerLot/lp.OuncesPerContract;
                if(parent.Lots<lp.MinimumLots||parent.Lots>lp.MaximumLots||parent.Lots%lp.LotStep!=0||contracts%lp.QuantityStep!=0||contracts*lp.OuncesPerContract!=parent.Lots*lp.OuncesPerLot) throw new InvalidOperationException("LP"+(i+1)+" cannot replicate the exact lot quantity; no rounding permitted");
                var tick=i==0?quote.Spot:quote.Future;decimal price=sides[i]==Side.Buy?tick.Ask:tick.Bid;
                decimal requested=i==0?parent.QuotedSpot:parent.QuotedFuture;
                if(requested>0&&Math.Abs(price-requested)>c.MaxPriceDeviation) throw new InvalidOperationException("LP quote moved beyond deviation limit");
                rows[i]=new LegOrder {Id=parent.Id+"-"+i,ParentId=parent.Id,Account=parent.Account,Provider=lp.Provider,Symbol=lp.Symbol,Side=sides[i],Lots=parent.Lots,Contracts=contracts,OuncesPerLot=lp.OuncesPerLot,OuncesPerContract=lp.OuncesPerContract,QuantityStep=lp.QuantityStep,ExpectedPrice=price,MaxSlippage=c.MaxSlippage};
            }
            return rows;
        }
    }
}
