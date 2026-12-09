using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
namespace Bridge.Core
{
    // Offline execution model only. No client completion or live ownership is
    // inferred from LP callbacks. Network waits never hold the state gate.
    public sealed class ReplicatedExecutionEngine : IDisposable
    {
        readonly BridgeConfig c;readonly IHubClient hub;readonly IJournal journal;
        readonly SemaphoreSlim gate=new SemaphoreSlim(1,1);
        readonly Dictionary<string,ParentRecord> parents=new Dictionary<string,ParentRecord>();
        readonly Dictionary<string,ParentRecord> owners=new Dictionary<string,ParentRecord>();
        readonly ConcurrentQueue<LegEvent> events=new ConcurrentQueue<LegEvent>();
        readonly Queue<DateTime> admissions=new Queue<DateTime>();
        readonly Queue<Tuple<DateTime,bool>> rejects=new Queue<Tuple<DateTime,bool>>();
        readonly ConcurrentQueue<string> alerts=new ConcurrentQueue<string>();
        readonly string hash;volatile bool enabled,reconciled,incident;int queued;long sends;
        public ReplicatedPricing Pricing { get; }
        public long Sends => Interlocked.Read(ref sends);
        public long Reports { get; private set; }
        public long Duplicates { get; private set; }
        public long RecoveryOrders { get; private set; }
        public Action<string,string> Audit { get; set; }=(id,message)=>{};
        public bool Ready => reconciled&&enabled&&!incident&&hub.Connected&&!File.Exists(c.KillFile)&&Pricing.Snapshot(hub.UtcNow).Safe;
        public ReplicatedExecutionEngine(BridgeConfig config,IHubClient client,IJournal store)
        {
            if(client==null||!client.IsSimulation) throw new NotSupportedException("Only simulated/dry-run transports are permitted until FxCubic ownership, closes and client completion are verified");
            c=JsonConvert.DeserializeObject<BridgeConfig>(JsonConvert.SerializeObject(config));c.Validate();
            if(c.ExecutionMode!=ExecutionMode.ReplicatedLots) throw new InvalidOperationException("Select ReplicatedLots mode");
            hub=client;journal=store;Pricing=new ReplicatedPricing(c);
            var economicConfig=new {Schema=1,c.Symbol,c.Spot,c.Future,c.LotOunces,c.ClientMinimumLots,c.ClientLotStep,c.BuyMapping,c.SellMapping,c.Pricing,c.AllowUnequalLotExposure};
            using(var sha=SHA256.Create()) hash=BitConverter.ToString(sha.ComputeHash(Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(economicConfig)))).Replace("-","");
            foreach(var p in store.Load())
            {
                if(p.ConfigHash!=hash) throw new InvalidOperationException("Journal configuration differs; explicit migration or a dedicated journal is required");
                parents.Add(p.Order.Id,p);foreach(var child in p.Children) owners.Add(child.Order.Id,p);
            }
            if(parents.Count>c.MaxTrackedParents) throw new InvalidOperationException("Journal exceeds active tracking limit; archive only after reconciliation");
            hub.OnPrice+=Pricing.Tick;hub.OnOrderEvent+=Enqueue;hub.OnDisconnected+=Disconnect;hub.OnEnabled+=Arm;
        }
        void Arm(bool value) { enabled=value; }
        void Disconnect() { enabled=false;reconciled=false; }
        void Enqueue(LegEvent e) { if(Interlocked.Increment(ref queued)>10000) {Interlocked.Decrement(ref queued);incident=true;return;} events.Enqueue(e); }
        public async Task Start()
        {
            LegOrder[] outstanding;
            await gate.WaitAsync();try {enabled=false;reconciled=false;outstanding=parents.Values.SelectMany(p=>p.Children).Select(x=>x.Order).ToArray();}finally{gate.Release();}
            await hub.SetVariable("user."+c.Symbol+".Enabled",false);
            hub.SubscribePrices();hub.SubscribeOrders();hub.SubscribeVariable();
            var replay=await hub.Reconcile(outstanding);
            await gate.WaitAsync();try
            {
                foreach(var e in replay) Apply(e);
                incident=incident||parents.Values.Any(p=>p.State==ParentState.CloseFailed||p.State==ParentState.UnwindFailed||p.Children.Any(x=>!x.Terminal));
                reconciled=true;
            }finally{gate.Release();}
        }
        public async Task<bool> Submit(ParentOrder input)
        {
            LegOrder[] plan=null;ParentRecord p=null;
            await gate.WaitAsync();try
            {
                if(input==null||string.IsNullOrWhiteSpace(input.Id)||input.Id.Length>80||string.IsNullOrWhiteSpace(input.Account)||!Enum.IsDefined(typeof(Side),input.Side)) throw new ArgumentException("Valid parent id, account and side required");
                var order=JsonConvert.DeserializeObject<ParentOrder>(JsonConvert.SerializeObject(input));
                ParentRecord old;
                if(parents.TryGetValue(order.Id,out old))
                {
                    if(JsonConvert.SerializeObject(old.Order)!=JsonConvert.SerializeObject(order)) throw new InvalidOperationException("Parent id reused with different content");
                    return false;
                }
                if(parents.Count>=c.MaxTrackedParents) throw new InvalidOperationException("Parent tracking limit reached");
                p=new ParentRecord {Order=order,ConfigHash=hash,State=ParentState.Received,Updated=hub.UtcNow};
                if(!journal.TryInsert(p)) return false;parents.Add(order.Id,p);
                try
                {
                    if(!Ready) throw new InvalidOperationException("Admission blocked: disconnected, stopped or unresolved execution");
                    if(order.Symbol!=null&&order.Symbol!=c.Symbol) throw new InvalidOperationException("Parent synthetic symbol mismatch");
                    if(order.Lots<c.ClientMinimumLots||order.Lots%c.ClientLotStep!=0) throw new InvalidOperationException("Invalid client lot minimum/step");
                    var now=hub.UtcNow;
                    if(now.DayOfWeek==DayOfWeek.Saturday||now.DayOfWeek==DayOfWeek.Sunday||now.TimeOfDay<TimeSpan.Parse(c.TradingStartUtc)||now.TimeOfDay>=TimeSpan.Parse(c.TradingEndUtc)) throw new InvalidOperationException("Outside trading hours");
                    if(c.RollStartUtc.HasValue&&now>=c.RollStartUtc&&now<=c.RollEndUtc&&order.CloseOf==null) throw new InvalidOperationException("Futures roll window");
                    var quote=Pricing.Snapshot(now);if(!quote.Safe) throw new InvalidOperationException(quote.Reason);
                    if(order.QuotedSynthetic.HasValue&&Math.Abs((order.Side==Side.Buy?quote.Ask:quote.Bid)-order.QuotedSynthetic.Value)>c.MaxPriceDeviation) throw new InvalidOperationException("Synthetic quote deviation");
                    while(admissions.Count>0&&(now-admissions.Peek()).TotalMinutes>=1) admissions.Dequeue();
                    if(admissions.Count>=c.MaxOrdersPerMinute) throw new InvalidOperationException("Order rate limit");
                    plan=order.CloseOf==null?ReplicationSizing.Create(order,c,quote):CreateClose(order,quote);
                    if(order.CloseOf==null) CheckRisk(order,plan);
                    if(plan.Select(l=>l.Id).Distinct().Count()!=plan.Length||plan.Any(l=>owners.ContainsKey(l.Id))) throw new InvalidOperationException("Child execution identity already exists");
                    p.Children.AddRange(plan.Select(l=>new ChildRecord {Order=l}));foreach(var l in plan) owners.Add(l.Id,p);
                    p.Deadline=now.AddMilliseconds(c.TimeoutMs);Save(p,order.CloseOf==null?ParentState.LegsSent:ParentState.Closing,"Write ahead: both replicated child intents");admissions.Enqueue(now);
                }
                catch(Exception e) when(e is InvalidOperationException||e is ArithmeticException) {Save(p,ParentState.BothFailed,e.Message);return false;}
            }finally{gate.Release();}
            await Dispatch(p,plan);return true;
        }
        LegOrder[] CreateClose(ParentOrder order,ReplicatedQuote quote)
        {
            ParentRecord original;
            if(!parents.TryGetValue(order.CloseOf,out original)||original.Order.CloseOf!=null||original.Order.Account!=order.Account||original.State!=ParentState.Done||order.Side==original.Order.Side) throw new InvalidOperationException("Close requires the same account and a confirmed original parent in the opposite direction");
            var origins=original.Children.Where(x=>!x.Order.Unwind).ToArray();var result=new List<LegOrder>();
            for(int i=0;i<origins.Length;i++)
            {
                var o=origins[i].Order;var lp=i==0?c.Spot:c.Future;
                if(o.Provider!=lp.Provider||o.Symbol!=lp.Symbol) throw new InvalidOperationException("Original LP contract/feed changed; explicit roll reconciliation required");
                decimal quantity=order.Lots*o.OuncesPerLot/o.OuncesPerContract;
                decimal reserved=parents.Values.SelectMany(p=>p.Children).Where(x=>x.Order.CloseOfChildId==o.Id&&!x.Terminal).Sum(x=>x.Order.Contracts-x.Filled);
                if(order.Lots<lp.MinimumLots||order.Lots>lp.MaximumLots||order.Lots%lp.LotStep!=0||quantity%o.QuantityStep!=0||quantity>Remaining(o.Id)-reserved) throw new InvalidOperationException("Close exceeds free position volume or LP lot increment");
                Side side=o.Side==Side.Buy?Side.Sell:Side.Buy;var tick=i==0?quote.Spot:quote.Future;
                result.Add(new LegOrder {Id=order.Id+"-"+i,ParentId=order.Id,Account=order.Account,Provider=o.Provider,Symbol=o.Symbol,Side=side,Lots=order.Lots,Contracts=quantity,OuncesPerContract=o.OuncesPerContract,OuncesPerLot=o.OuncesPerLot,QuantityStep=o.QuantityStep,CloseOfChildId=o.Id,ExpectedPrice=side==Side.Buy?tick.Ask:tick.Bid,MaxSlippage=c.MaxSlippage});
            }
            return result.ToArray();
        }
        decimal Remaining(string originId)
        {
            decimal remaining=RawRemaining(originId);
            if(remaining<0) throw new InvalidOperationException("Over-close detected; reconciliation required");
            return remaining;
        }
        decimal RawRemaining(string originId)
        {
            var owner=owners[originId];var origin=owner.Children.Single(x=>x.Order.Id==originId);
            decimal closed=parents.Values.SelectMany(p=>p.Children).Where(x=>x.Order.CloseOfChildId==originId).Sum(x=>x.Filled);
            return origin.Filled-closed;
        }
        decimal Gross(string account=null)
        {
            decimal sum=0;
            foreach(var p in parents.Values.Where(x=>x.Order.CloseOf==null&&(account==null||x.Order.Account==account)))
                foreach(var x in p.Children.Where(x=>!x.Order.Unwind)) sum+=(Math.Abs(RawRemaining(x.Order.Id))+(x.Terminal?0:x.Order.Contracts-x.Filled))*x.Order.OuncesPerContract;
            return sum;
        }
        void CheckRisk(ParentOrder order,LegOrder[] plan)
        {
            while(rejects.Count>0&&(hub.UtcNow-rejects.Peek().Item1).TotalSeconds>c.RejectWindowSeconds) rejects.Dequeue();
            if(rejects.Count>=c.RejectMinimumSamples&&(decimal)rejects.Count(x=>x.Item2)/rejects.Count>c.MaxRejectRate) throw new InvalidOperationException("LP rejection/partial-fill rate limit");
            decimal gross=plan.Sum(x=>x.Contracts*x.OuncesPerContract);
            if(Gross()+gross>c.MaxGrossOunces||Gross()+gross>c.MaxOpenOunces*2) throw new InvalidOperationException("Gross exposure limit");
            // Conservative one-sided fill bound; equal-lot legs are not assumed
            // delta-neutral while either LP result remains outstanding.
            if(plan.Max(x=>x.Contracts*x.OuncesPerContract)>c.MaxNetOunces||Gross()+gross>c.MaxNetOunces*2) throw new InvalidOperationException("Net/one-sided exposure limit");
            decimal limit;if(c.AccountMaxOunces.TryGetValue(order.Account,out limit)&&Gross(order.Account)+gross>limit) throw new InvalidOperationException("Account gross exposure limit");
        }
        async Task Dispatch(ParentRecord p,IReadOnlyList<LegOrder> plan)
        {
            if(plan.Count==0) return;
            // Every reduction must target an original child and oppose that exact
            // position. A failed close never authorizes reopening its counterpart.
            await gate.WaitAsync();
            try
            {
                foreach(var leg in plan.Where(x=>x.CloseOfChildId!=null))
                {
                    ParentRecord original;
                    if(!owners.TryGetValue(leg.CloseOfChildId,out original)) throw new InvalidOperationException("Unknown close target");
                    var target=original.Children.Single(x=>x.Order.Id==leg.CloseOfChildId).Order;
                    if(target.CloseOfChildId!=null||target.Account!=leg.Account||target.Provider!=leg.Provider||target.Symbol!=leg.Symbol||target.Side==leg.Side)
                        throw new InvalidOperationException("Close identity or reducing direction mismatch; dispatch refused");
                }
            }
            finally {gate.Release();}
            try {Interlocked.Add(ref sends,plan.Count);await hub.SendLegOrders(plan);}
            catch(Exception e)
            {
                await gate.WaitAsync();try {incident=true;Save(p,p.State,"Send outcome uncertain: "+e.GetType().Name);}finally{gate.Release();}
                await hub.SendNotification(p.Order.Id+": send uncertain; originals will not be retried");
            }
        }
        public async Task Pump()
        {
            var plans=new List<Tuple<ParentRecord,LegOrder[]>>();
            await gate.WaitAsync();try
            {
                LegEvent e;while(events.TryDequeue(out e)){Interlocked.Decrement(ref queued);Apply(e);}
                foreach(var p in parents.Values.ToArray())
                {
                    try
                    {
                        var plan=p.Order.CloseOf==null?ResolveOpen(p):ResolveClose(p);
                        if(plan.Length>0) plans.Add(Tuple.Create(p,plan));
                    }
                    catch(InvalidOperationException error) {Fail(p,error.Message);}
                }
            }finally{gate.Release();}
            await Task.WhenAll(plans.Select(x=>Dispatch(x.Item1,x.Item2)));
            string alert;while(alerts.TryDequeue(out alert))
            {
                try {await hub.SendNotification(alert);}catch(Exception error){incident=true;Audit("notification","Alert delivery failed: "+error.GetType().Name);}
            }
        }
        void Apply(LegEvent e)
        {
            Reports++;ParentRecord p;
            if(e==null||string.IsNullOrWhiteSpace(e.Id)||!owners.TryGetValue(e.Id,out p)){incident=true;Audit("unknown","Unmatched execution report");return;}
            var child=p.Children.Single(x=>x.Order.Id==e.Id);
            if(e.FilledContracts<child.Filled) return;
            if(e.FilledContracts<0||e.FilledContracts>child.Order.Contracts||e.FilledContracts%child.Order.QuantityStep!=0||(e.FilledContracts>0&&e.AveragePrice<=0)) {Fail(p,"Invalid execution report");return;}
            if(child.Terminal&&e.FilledContracts==child.Filled)
            {
                if(e.AveragePrice!=child.Price||e.Rejected!=child.Rejected) Fail(p,"Conflicting terminal execution report");else Duplicates++;
                return;
            }
            if(!child.Terminal&&e.Terminal) {rejects.Enqueue(Tuple.Create(hub.UtcNow,e.Rejected||e.FilledContracts<child.Order.Contracts));while(rejects.Count>10000) rejects.Dequeue();}
            child.Filled=e.FilledContracts;child.Price=e.AveragePrice;child.Terminal|=e.Terminal;child.Rejected|=e.Rejected;
            if(e.FilledContracts>0&&Math.Abs(e.AveragePrice-child.Order.ExpectedPrice)>child.Order.MaxSlippage) {incident=true;p.RecoveryRequired=true;Save(p,p.Order.CloseOf==null?ParentState.Unwinding:ParentState.Closing,"Execution slippage breach; reduce remaining exposure");}
            Save(p,p.State,"Cumulative report "+e.Id,true);
        }
        LegOrder[] ResolveOpen(ParentRecord p)
        {
            var legs=p.Children.Where(x=>!x.Order.Unwind).ToArray();if(legs.Length!=2||p.State==ParentState.UnwindFailed||p.State==ParentState.Done) return Array.Empty<LegOrder>();
            bool terminal=legs.All(x=>x.Terminal);
            if(p.State!=ParentState.Unwinding&&p.State!=ParentState.Unwound)
            {
                if(!p.RecoveryRequired&&terminal&&legs.All(x=>x.Filled==x.Order.Contracts&&!x.Rejected))
                {
                    p.MatchedLots=p.Order.Lots;p.MatchedOunces=p.Order.Lots*c.LotOunces;p.ComposedPrice=Pricing.Compose(legs[0].Price,legs[1].Price,p.Order.Side);Save(p,ParentState.Done,"Both replicated lot quantities filled (simulation; no client confirmation)");return Array.Empty<LegOrder>();
                }
                if(!terminal&&hub.UtcNow<p.Deadline&&!legs.Any(x=>x.Rejected)) return Array.Empty<LegOrder>();
                p.RecoveryRequired=true;
                if(!terminal) incident=true;
                if(legs.All(x=>x.Filled==0)) {Save(p,ParentState.BothFailed,terminal?"Both legs failed":"Timeout: outcomes unknown; reconcile, never resend originals");return Array.Empty<LegOrder>();}
                Save(p,ParentState.Unwinding,"Incomplete replicated fill: flatten all attributable exposure");QueueAlert(p,"Incomplete pair; reducing verified exposure");
            }
            var result=new List<LegOrder>();bool pending=false;
            foreach(var origin in legs)
            {
                decimal remaining=Remaining(origin.Order.Id);
                var previous=p.Children.Where(x=>x.Order.Unwind&&x.Order.CloseOfChildId==origin.Order.Id).ToArray();
                if(previous.Any(x=>!x.Terminal))
                {
                    pending=true;if(hub.UtcNow>=p.Deadline) Fail(p,"Unwind result unknown; no automatic retry");continue;
                }
                if(remaining==0) continue;
                if(previous.Length>=c.UnwindRetries) {Fail(p,"Unwind retry limit reached");continue;}
                var leg=Recovery(p,origin.Order,remaining,previous.Length,true);
                if(leg==null) continue;Add(p,leg);result.Add(leg);pending=true;
            }
            if(!pending&&p.State!=ParentState.UnwindFailed){p.MatchedLots=0;p.MatchedOunces=0;Save(p,ParentState.Unwound,"Known exposure flattened; late original fills remain monitored");}
            return result.ToArray();
        }
        LegOrder[] ResolveClose(ParentRecord p)
        {
            if(p.Children.Count==0||p.State==ParentState.BothFailed) return Array.Empty<LegOrder>();
            var roots=p.Children.Where(x=>!x.Order.Unwind).ToArray();var result=new List<LegOrder>();bool complete=true;
            if(p.State==ParentState.CloseFailed)
            {
                if(!p.Children.All(x=>x.Terminal)||roots.Any(root=>p.Children.Where(x=>x.Order.CloseOfChildId==root.Order.CloseOfChildId).Sum(x=>x.Filled)!=root.Order.Contracts)) return Array.Empty<LegOrder>();
                Save(p,ParentState.Closing,"Late close confirmation reconciled; admission remains latched for review");
            }
            foreach(var root in roots)
            {
                var related=p.Children.Where(x=>x.Order.CloseOfChildId==root.Order.CloseOfChildId).ToArray();
                decimal remaining=root.Order.Contracts-related.Sum(x=>x.Filled);
                if(remaining<0){Fail(p,"Over-close report");continue;}
                if(remaining==0) continue;complete=false;
                if(related.Any(x=>!x.Terminal)) {if(hub.UtcNow>=p.Deadline) Fail(p,"Close outcome unknown; no blind retry");continue;}
                if(related.Count(x=>x.Order.Unwind)>=c.UnwindRetries) {Fail(p,"Close recovery retries exhausted");continue;}
                // Retry only definitively remaining close volume, in the SAME
                // closing direction; never reopen a successfully closed leg.
                var leg=Recovery(p,root.Order,remaining,related.Length-1,false);
                if(leg!=null){Add(p,leg);result.Add(leg);}
            }
            if(complete&&p.State!=ParentState.CloseFailed)
            {
                var averages=roots.Select(root=>p.Children.Where(x=>x.Order.CloseOfChildId==root.Order.CloseOfChildId).Sum(x=>x.Filled*x.Price)/root.Order.Contracts).ToArray();
                p.MatchedLots=p.Order.Lots;p.ComposedPrice=Pricing.Compose(averages[0],averages[1],p.Order.Side);Save(p,ParentState.Closed,"Both LP positions closed (simulation)");
            }
            return result.ToArray();
        }
        LegOrder Recovery(ParentRecord p,LegOrder origin,decimal quantity,int attempt,bool unwind)
        {
            Tick tick;
            try {tick=Pricing.Leg(origin.Provider,origin.Symbol,hub.UtcNow);}catch(InvalidOperationException error){Fail(p,error.Message);return null;}
            if(quantity%origin.QuantityStep!=0){Fail(p,"Recovery quantity below LP increment");return null;}
            var lp=origin.Provider==c.Spot.Provider?c.Spot:c.Future;
            decimal lots=quantity*origin.OuncesPerContract/origin.OuncesPerLot;
            if(lots<lp.MinimumLots||lots%lp.LotStep!=0){Fail(p,"Recovery residual is below LP minimum lot");return null;}
            Side side=unwind?(origin.Side==Side.Buy?Side.Sell:Side.Buy):origin.Side;
            return new LegOrder {Id=origin.Id+(unwind?"-U":"-C")+attempt,ParentId=p.Order.Id,Account=p.Order.Account,Provider=origin.Provider,Symbol=origin.Symbol,Side=side,Lots=lots,Contracts=quantity,OuncesPerContract=origin.OuncesPerContract,OuncesPerLot=origin.OuncesPerLot,QuantityStep=origin.QuantityStep,Unwind=true,CloseOfChildId=unwind?origin.Id:origin.CloseOfChildId,ExpectedPrice=side==Side.Buy?tick.Ask:tick.Bid,MaxSlippage=c.MaxSlippage};
        }
        void Add(ParentRecord p,LegOrder leg){p.Children.Add(new ChildRecord {Order=leg});owners.Add(leg.Id,p);p.Deadline=hub.UtcNow.AddMilliseconds(c.TimeoutMs);RecoveryOrders++;Save(p,p.State,"Write ahead: recovery "+leg.Id);}
        void QueueAlert(ParentRecord p,string reason){if(alerts.Count<1000) alerts.Enqueue(p.Order.Id+": "+reason);else incident=true;}
        void Fail(ParentRecord p,string reason){incident=true;var state=p.Order.CloseOf==null?ParentState.UnwindFailed:ParentState.CloseFailed;bool changed=p.State!=state||p.Reason!=reason;Save(p,state,reason);if(changed)QueueAlert(p,reason);}
        void Save(ParentRecord p,ParentState state,string reason,bool force=false){if(!force&&p.State==state&&p.Reason==reason)return;p.State=state;p.Reason=reason;p.Updated=hub.UtcNow;journal.Save(p,reason);Audit(p.Order.Id,state+": "+reason);}
        public async Task<ParentRecord[]> Snapshot(){await gate.WaitAsync();try{return JsonConvert.DeserializeObject<ParentRecord[]>(JsonConvert.SerializeObject(parents.Values));}finally{gate.Release();}}
        public async Task<object> ExposureSnapshot()
        {
            await gate.WaitAsync();try
            {
                var rows=parents.Values.Where(p=>p.Order.CloseOf==null).SelectMany(p=>p.Children.Where(x=>!x.Order.Unwind).Select(x=>new {parent_id=p.Order.Id,child_id=x.Order.Id,provider=x.Order.Provider,symbol=x.Order.Symbol,side=x.Order.Side.ToString(),account=x.Order.Account,position_id=x.Order.Id,open_outcome_unknown=!x.Terminal,close_outcome_unknown=parents.Values.SelectMany(q=>q.Children).Any(q=>q.Order.CloseOfChildId==x.Order.Id&&!q.Terminal),remaining_contracts=RawRemaining(x.Order.Id),remaining_lots=RawRemaining(x.Order.Id)*x.Order.OuncesPerContract/x.Order.OuncesPerLot,remaining_ounces=RawRemaining(x.Order.Id)*x.Order.OuncesPerContract})).ToArray();
                return new {gross_ounces=Gross(),net_ounces=rows.Sum(x=>(x.side==Side.Buy.ToString()?1:-1)*x.remaining_ounces),positions=rows,close_requests=parents.Values.Where(p=>p.Order.CloseOf!=null).Select(p=>new {request_id=p.Order.Id,position_pair_id=p.Order.CloseOf,account=p.Order.Account,status=p.State.ToString(),reason=p.Reason,remaining= p.Children.Where(x=>!x.Order.Unwind).Select(root=>new {position_id=root.Order.CloseOfChildId,remaining_contracts=root.Order.Contracts-p.Children.Where(x=>x.Order.CloseOfChildId==root.Order.CloseOfChildId).Sum(x=>x.Filled),outcome_unknown=p.Children.Any(x=>x.Order.CloseOfChildId==root.Order.CloseOfChildId&&!x.Terminal)}).ToArray()}).ToArray()};
            }finally{gate.Release();}
        }
        public void Dispose(){hub.OnPrice-=Pricing.Tick;hub.OnOrderEvent-=Enqueue;hub.OnDisconnected-=Disconnect;hub.OnEnabled-=Arm;gate.Dispose();}
    }
}
