using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Bridge.Core;
using Bridge.Hub;
using Newtonsoft.Json;
using Xunit;
namespace Bridge.Tests
{
    public sealed class ReplicationTests
    {
        sealed class Fixture:IDisposable
        {
            public readonly string DirectoryPath=Path.Combine(Path.GetTempPath(),"replicated-"+Guid.NewGuid().ToString("N"));
            public BridgeConfig Config;public readonly SimulatedHub Hub=new SimulatedHub();public SqliteJournal Store;public ReplicatedExecutionEngine Engine;
            public Fixture(Action<BridgeConfig> change=null)
            {
                Directory.CreateDirectory(DirectoryPath);
                Config=new BridgeConfig {ExecutionMode=ExecutionMode.ReplicatedLots,RecoveryHoldMs=0,MaxRejectRate=1,DbPath=Path.Combine(DirectoryPath,"replicated.db"),KillFile=Path.Combine(DirectoryPath,"STOP")};
                Config.Future.OuncesPerContract=100;Config.Future.QuantityStep=.01m;
                change?.Invoke(Config);Config.Validate();Store=new SqliteJournal(Config.DbPath);Engine=new ReplicatedExecutionEngine(Config,Hub,Store);
                Engine.Start().GetAwaiter().GetResult();Hub.Arm();Tick();
            }
            public void Tick(decimal spotBid=3000,decimal spotAsk=3001,decimal futureBid=2999,decimal futureAsk=3000)
            {
                Hub.Tick(new Tick {Provider=Config.Spot.Provider,Symbol=Config.Spot.Symbol,Bid=spotBid,Ask=spotAsk,Time=Hub.UtcNow});
                Hub.Tick(new Tick {Provider=Config.Future.Provider,Symbol=Config.Future.Symbol,Bid=futureBid,Ask=futureAsk,Time=Hub.UtcNow});
            }
            public ParentOrder Open(string id="open",Side side=Side.Buy,decimal lots=.01m) => new ParentOrder {Id=id,Account="client",Symbol=Config.Symbol,Side=side,Lots=lots};
            public ParentOrder Close(string id="close",string parent="open",decimal lots=.01m,Side side=Side.Sell) => new ParentOrder {Id=id,Account="client",Symbol=Config.Symbol,Side=side,Lots=lots,CloseOf=parent};
            public async Task Drain(){for(int i=0;i<8;i++) await Engine.Pump();}
            public async Task<ParentRecord> Parent(string id="open") => (await Engine.Snapshot()).Single(x=>x.Order.Id==id);
            public decimal RemainingLots(object exposure) => Newtonsoft.Json.Linq.JObject.FromObject(exposure)["positions"].Sum(x=>(decimal)x["remaining_lots"]);
            public void Dispose(){Engine.Dispose();Hub.Dispose();Store.Dispose();System.Data.SQLite.SQLiteConnection.ClearAllPools();Directory.Delete(DirectoryPath,true);}
        }
        [Theory][InlineData(Side.Buy,Side.Buy,Side.Sell)][InlineData(Side.Sell,Side.Sell,Side.Buy)]
        public async Task ExactPointZeroOneLotsAreReplicatedAndNeverPercentageSplit(Side parent,Side spot,Side future)
        {
            using(var f=new Fixture())
            {
                Assert.True(await f.Engine.Submit(f.Open(side:parent)));await f.Drain();
                Assert.Equal(new[]{.01m,.01m},f.Hub.Sent.Select(x=>x.Lots));
                Assert.Equal(new[]{1m,.01m},f.Hub.Sent.Select(x=>x.Contracts));
                Assert.Equal(spot,f.Hub.Sent[0].Side);Assert.Equal(future,f.Hub.Sent[1].Side);
                var p=await f.Parent();Assert.Equal(ParentState.Done,p.State);Assert.Equal(.01m,p.MatchedLots);Assert.False(p.ClientConfirmed);
                Assert.Equal(parent==Side.Buy?10002m:10000m,p.ComposedPrice);
            }
        }
        [Theory][InlineData(.01)][InlineData(.02)][InlineData(.10)][InlineData(1.00)]
        public async Task DifferentClientVolumesReplicateToBothLps(decimal lots)
        {
            using(var f=new Fixture()) {Assert.True(await f.Engine.Submit(f.Open(lots:lots)));await f.Drain();Assert.All(f.Hub.Sent,x=>Assert.Equal(lots,x.Lots));}
        }
        [Fact] public void SyntheticPricesRespectSignedExposureAndOutwardRounding()
        {
            using(var f=new Fixture(c=>{c.Pricing.BidMarkup=.003m;c.Pricing.AskMarkup=.004m;c.Pricing.TickSize=.05m;}))
            {var q=f.Engine.Pricing.Snapshot(f.Hub.UtcNow);Assert.True(q.Safe);Assert.Equal(9999.95m,q.Bid);Assert.Equal(10002.05m,q.Ask);}
        }
        [Theory][InlineData("stale")][InlineData("crossed")][InlineData("skew")][InlineData("future")][InlineData("trade-down")][InlineData("local-time")]
        public async Task BadSourceQuotesBlockBothSends(string fault)
        {
            using(var f=new Fixture())
            {
                var time=f.Hub.UtcNow;decimal bid=3000,ask=3001;bool connected=true;
                if(fault=="stale") {f.Hub.UtcNow=f.Hub.UtcNow.AddSeconds(5);time=f.Hub.UtcNow;}
                if(fault=="crossed") bid=3002;
                if(fault=="skew") time=time.AddMilliseconds(101);
                if(fault=="future") time=time.AddSeconds(1);
                if(fault=="trade-down") connected=false;
                if(fault=="local-time") time=DateTime.SpecifyKind(time,DateTimeKind.Local);
                f.Hub.Tick(new Tick {Provider="LP1",Symbol="XAUUSD",Bid=bid,Ask=ask,Time=time,TradeConnected=connected});
                Assert.False(await f.Engine.Submit(f.Open()));Assert.Empty(f.Hub.Sent);
            }
        }
        [Fact] public void OlderTicksCannotReplaceNewerPrice()
        {
            using(var f=new Fixture()) {f.Hub.Tick(new Tick {Provider="LP1",Symbol="XAUUSD",Bid=100,Ask=101,Time=f.Hub.UtcNow.AddMilliseconds(-1)});Assert.Equal(10000,f.Engine.Pricing.Snapshot(f.Hub.UtcNow).Bid);}
        }
        [Theory][InlineData(0)][InlineData(-.01)][InlineData(.001)][InlineData(.015)]
        public async Task InvalidClientLotSizesRejectBeforeEitherSend(decimal lots)
        {using(var f=new Fixture()){Assert.False(await f.Engine.Submit(f.Open(lots:lots)));Assert.Empty(f.Hub.Sent);}}
        [Fact] public async Task WholeFuturesContractsCannotBeSilentlyRounded()
        {
            using(var f=new Fixture(c=>c.Future.QuantityStep=1)) {Assert.False(await f.Engine.Submit(f.Open()));Assert.Empty(f.Hub.Sent);Assert.Contains("exact lot",(await f.Parent()).Reason);}
        }
        [Fact] public void UnequalLotContractSizesRequireExplicitRiskOptIn()
        {var c=new BridgeConfig {ExecutionMode=ExecutionMode.ReplicatedLots};c.Future.OuncesPerLot=1000;Assert.Throws<InvalidOperationException>(()=>c.Validate());}
        [Fact] public async Task ExplicitUnequalContractsKeepLotsEqualAndExposePhysicalResidual()
        {
            using(var f=new Fixture(c=>{c.Future.OuncesPerLot=1000;c.AllowUnequalLotExposure=true;c.Pricing.Offset=100000;}))
            {
                Assert.True(await f.Engine.Submit(f.Open()));await f.Drain();Assert.All(f.Hub.Sent,x=>Assert.Equal(.01m,x.Lots));
                var e=Newtonsoft.Json.Linq.JObject.FromObject(await f.Engine.ExposureSnapshot());Assert.Equal(-9m,(decimal)e["net_ounces"]);Assert.Equal(11m,(decimal)e["gross_ounces"]);
            }
        }
        [Theory][InlineData(Side.Buy,Side.Sell)][InlineData(Side.Sell,Side.Buy)]
        public async Task LinkedCloseReversesBothOriginalLegsWithoutOpeningAnotherPair(Side opening,Side closing)
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open(side:opening));await f.Drain();Assert.True(await f.Engine.Submit(f.Close(side:closing)));await f.Drain();
                Assert.Equal(ParentState.Closed,(await f.Parent("close")).State);Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));
                Assert.Equal(new[]{"open-0","open-1"},f.Hub.Sent.Skip(2).Select(x=>x.CloseOfChildId));Assert.All(f.Hub.Sent.Skip(2),x=>Assert.Equal(.01m,x.Lots));
            }
        }
        [Fact] public async Task PartialClosesAndDuplicateRequestsCannotOverClose()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open(lots:.02m));await f.Drain();await f.Engine.Submit(f.Close());await f.Drain();
                Assert.False(await f.Engine.Submit(f.Close()));Assert.True(await f.Engine.Submit(f.Close("second")));await f.Drain();
                Assert.False(await f.Engine.Submit(f.Close("too-many")));Assert.Equal(6,f.Hub.Sent.Count);Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));
            }
        }
        [Fact] public async Task CloseCannotTargetAnotherAccountOrWrongParentSide()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();var close=f.Close();close.Account="another";
                Assert.False(await f.Engine.Submit(close));Assert.False(await f.Engine.Submit(f.Close("wrong-side",side:Side.Buy)));Assert.Equal(2,f.Hub.Sent.Count);
            }
        }
        [Fact] public async Task DefinitiveCloseRejectionRetriesOnlyTheRemainingSideNeverReopensTheOther()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();
                f.Hub.Behavior=l=>new LegEvent {Id=l.Id,FilledContracts=l.Provider=="LP2"&&!l.Unwind?0:l.Contracts,AveragePrice=l.ExpectedPrice,Terminal=true,Rejected=l.Provider=="LP2"&&!l.Unwind};
                await f.Engine.Submit(f.Close());await f.Drain();Assert.Equal(ParentState.Closed,(await f.Parent("close")).State);
                var retry=Assert.Single(f.Hub.Sent,x=>x.Unwind);Assert.Equal("LP2",retry.Provider);Assert.Equal(Side.Buy,retry.Side);Assert.Equal("open-1",retry.CloseOfChildId);
                Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));
            }
        }
        [Fact] public async Task ExhaustedCloseRetainsIdentifiedExposureAndNeverReopensSuccessfulLeg()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();
                f.Hub.Behavior=l=>new LegEvent {Id=l.Id,FilledContracts=l.Provider=="LP2"?0:l.Contracts,AveragePrice=l.Provider=="LP2"?0:l.ExpectedPrice,Terminal=true,Rejected=l.Provider=="LP2"};
                var close=f.Close();close.Id=new ParentOrder().Id;
                await f.Engine.Submit(close);await f.Drain();
                Assert.Equal(ParentState.CloseFailed,(await f.Parent(close.Id)).State);
                Assert.Single(f.Hub.Sent.Skip(2),x=>x.Provider=="LP1");
                Assert.All(f.Hub.Sent.Skip(2),x=>{Assert.Equal(x.Provider=="LP1"?Side.Sell:Side.Buy,x.Side);Assert.Equal(x.Provider=="LP1"?"open-0":"open-1",x.CloseOfChildId);});
                var exposure=Newtonsoft.Json.Linq.JObject.FromObject(await f.Engine.ExposureSnapshot());
                Assert.Equal(.01m,(decimal)exposure["positions"][1]["remaining_lots"]);
                Assert.Equal("open-1",(string)exposure["positions"][1]["position_id"]);
                Assert.Equal(close.Id,(string)exposure["close_requests"][0]["request_id"]);
                Assert.Equal("CloseFailed",(string)exposure["close_requests"][0]["status"]);
                Assert.Equal(.01m,(decimal)exposure["close_requests"][0]["remaining"][1]["remaining_contracts"]);
                int sent=f.Hub.Sent.Count;await f.Drain();Assert.Equal(sent,f.Hub.Sent.Count);
            }
        }
        [Theory][InlineData("closed")][InlineData("rejected")][InlineData("unwound")][InlineData("failed-close")]
        public async Task StableTerminalStatesDoNotContinuouslyWriteJournalsOrAlerts(string scenario)
        {
            using(var f=new Fixture())
            {
                if(scenario=="rejected"||scenario=="unwound")
                    f.Hub.Behavior=l=>new LegEvent {Id=l.Id,FilledContracts=l.Unwind||scenario=="unwound"&&l.Provider=="LP1"?l.Contracts:0,AveragePrice=l.ExpectedPrice,Terminal=true,Rejected=!l.Unwind&&(scenario=="rejected"||l.Provider=="LP2")};
                await f.Engine.Submit(f.Open());await f.Drain();
                if(scenario=="closed"||scenario=="failed-close")
                {
                    if(scenario=="failed-close")f.Hub.Behavior=l=>new LegEvent {Id=l.Id,FilledContracts=l.Provider=="LP2"?0:l.Contracts,AveragePrice=l.ExpectedPrice,Terminal=true,Rejected=l.Provider=="LP2"};
                    await f.Engine.Submit(f.Close());await f.Drain();
                }
                int writes=0;f.Engine.Audit=(id,message)=>writes++;int alerts=f.Hub.Alerts.Count;int sends=f.Hub.Sent.Count;
                for(int i=0;i<100;i++)await f.Engine.Pump();
                Assert.Equal(0,writes);Assert.Equal(alerts,f.Hub.Alerts.Count);Assert.Equal(sends,f.Hub.Sent.Count);
            }
        }
        [Fact] public void MissingRequestIdsAreGeneratedOnceAndRemainUnique()
        {
            var first=new ParentOrder();var second=new ParentOrder();
            Assert.NotEqual(first.Id,second.Id);Assert.True(Guid.TryParseExact(first.Id,"N",out _));
            Assert.Equal(first.Id,JsonConvert.DeserializeObject<ParentOrder>(JsonConvert.SerializeObject(first)).Id);
        }
        [Fact] public async Task UnknownCloseIsNotRetriedAndLateConfirmationUpdatesExposure()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();
                f.Hub.Behavior=l=>l.Provider=="LP2"?null:new LegEvent {Id=l.Id,FilledContracts=l.Contracts,AveragePrice=l.ExpectedPrice,Terminal=true};
                await f.Engine.Submit(f.Close());await f.Drain();f.Hub.UtcNow=f.Hub.UtcNow.AddMilliseconds(1001);f.Tick();await f.Drain();
                Assert.Equal(ParentState.CloseFailed,(await f.Parent("close")).State);Assert.Equal(4,f.Hub.Sent.Count);
                f.Hub.Emit(new LegEvent {Id="close-1",FilledContracts=.01m,AveragePrice=3000,Terminal=true});await f.Drain();
                Assert.Equal(ParentState.Closed,(await f.Parent("close")).State);Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));Assert.False(f.Engine.Ready);
            }
        }
        [Theory][InlineData("reject")][InlineData("partial")]
        public async Task IncompleteOpensFlattenAllAttributableLots(string fault)
        {
            using(var f=new Fixture())
            {
                f.Hub.Behavior=l=>new LegEvent {Id=l.Id,FilledContracts=l.Unwind?l.Contracts:l.Provider=="LP1"?l.Contracts:fault=="reject"?0:.01m,AveragePrice=l.ExpectedPrice,Terminal=true,Rejected=!l.Unwind&&l.Provider=="LP2"&&fault=="reject"};
                Assert.True(await f.Engine.Submit(f.Open(lots:.02m)));await f.Drain();Assert.Equal(ParentState.Unwound,(await f.Parent()).State);
                Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));Assert.All(f.Hub.Sent.Where(x=>x.Unwind),x=>Assert.NotNull(x.CloseOfChildId));
            }
        }
        [Fact] public async Task TimeoutRetainsUnknownExposureAndLateFillsRecoverWithoutResubmittingOriginals()
        {
            using(var f=new Fixture())
            {
                f.Hub.Behavior=l=>l.Provider=="LP2"&&!l.Unwind?null:new LegEvent {Id=l.Id,FilledContracts=l.Contracts,AveragePrice=l.ExpectedPrice,Terminal=true};
                await f.Engine.Submit(f.Open());await f.Drain();f.Hub.UtcNow=f.Hub.UtcNow.AddMilliseconds(1001);f.Tick();await f.Drain();
                Assert.False(f.Engine.Ready);Assert.Single((await f.Parent()).Children,x=>!x.Terminal);
                f.Hub.Emit(new LegEvent {Id="open-1",FilledContracts=.01m,AveragePrice=2999,Terminal=true});await f.Drain();
                Assert.Equal(ParentState.Unwound,(await f.Parent()).State);Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));Assert.Equal(2,f.Hub.Sent.Count(x=>!x.Unwind));
            }
        }
        [Fact] public async Task RecoveryCanCloseHealthyLpWhenFailedLpFeedIsDown()
        {
            using(var f=new Fixture())
            {
                f.Hub.Behavior=l=>new LegEvent {Id=l.Id,FilledContracts=l.Provider=="LP2"?0:l.Contracts,AveragePrice=l.ExpectedPrice,Terminal=true,Rejected=l.Provider=="LP2"};
                await f.Engine.Submit(f.Open());f.Hub.Tick(new Tick {Provider="LP2",Symbol="XAUUSD_FUT",Bid=2999,Ask=3000,Time=f.Hub.UtcNow,TradeConnected=false});await f.Drain();
                Assert.Equal(ParentState.Unwound,(await f.Parent()).State);Assert.Single(f.Hub.Sent,x=>x.Unwind);
            }
        }
        [Fact] public async Task UnknownRecoveryNeverBlindlyRetries()
        {
            using(var f=new Fixture())
            {
                f.Hub.Behavior=l=>l.Unwind?null:new LegEvent {Id=l.Id,FilledContracts=l.Provider=="LP1"?l.Contracts:0,AveragePrice=l.ExpectedPrice,Terminal=true,Rejected=l.Provider=="LP2"};
                await f.Engine.Submit(f.Open());await f.Drain();f.Hub.UtcNow=f.Hub.UtcNow.AddMilliseconds(1001);f.Tick();await f.Drain();
                Assert.Equal(ParentState.UnwindFailed,(await f.Parent()).State);Assert.Single(f.Hub.Sent,x=>x.Unwind);
            }
        }
        [Fact] public async Task BothIntentsAreDurableBeforeDispatchAndSlowSendsDoNotLockOtherParents()
        {
            using(var f=new Fixture())
            {
                var release=new TaskCompletionSource<bool>();var arrived=new TaskCompletionSource<bool>();int count=0;
                f.Hub.BeforeSend=legs=>{Assert.All(legs,l=>Assert.Contains(f.Store.Load().Single(p=>p.Order.Id==l.ParentId).Children,x=>x.Order.Id==l.Id));if(System.Threading.Interlocked.Increment(ref count)==2) arrived.SetResult(true);return release.Task;};
                var first=f.Engine.Submit(f.Open());var second=f.Engine.Submit(f.Open("another"));
                Assert.Same(arrived.Task,await Task.WhenAny(arrived.Task,Task.Delay(2000)));release.SetResult(true);await Task.WhenAll(first,second);await f.Drain();Assert.Equal(4,f.Hub.Sent.Count);
            }
        }
        [Fact] public async Task DuplicateCallbacksCannotCreateAnotherUnwindAndConflictsLatch()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();
                for(int i=0;i<100;i++) f.Hub.Emit(new LegEvent {Id="open-0",FilledContracts=1,AveragePrice=3001,Terminal=true});
                await f.Drain();Assert.Equal(100,f.Engine.Duplicates);Assert.Equal(2,f.Hub.Sent.Count);
                f.Hub.Emit(new LegEvent {Id="open-0",FilledContracts=1,AveragePrice=3000,Terminal=true});await f.Drain();Assert.False(f.Engine.Ready);
            }
        }
        [Fact] public async Task RestartReconcilesWithoutReplayingOriginalSendsOrCloses()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();await f.Engine.Submit(f.Close());await f.Drain();
                f.Engine.Dispose();f.Engine=new ReplicatedExecutionEngine(f.Config,f.Hub,f.Store);await f.Engine.Start();f.Hub.Arm();f.Tick();await f.Drain();
                Assert.False(await f.Engine.Submit(f.Open()));Assert.False(await f.Engine.Submit(f.Close()));Assert.Equal(4,f.Hub.Sent.Count);Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));
            }
        }
        [Fact] public async Task ConcurrentClosesReserveOnlyTheirOwnRemainingVolume()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Engine.Submit(f.Open("other"));await f.Drain();
                var release=new TaskCompletionSource<bool>();var arrived=new TaskCompletionSource<bool>();int count=0;
                f.Hub.BeforeSend=legs=>{if(System.Threading.Interlocked.Increment(ref count)==2)arrived.SetResult(true);return release.Task;};
                var first=f.Engine.Submit(f.Close());var second=f.Engine.Submit(f.Close("close-other","other"));
                Assert.Same(arrived.Task,await Task.WhenAny(arrived.Task,Task.Delay(2000)));
                Assert.False(await f.Engine.Submit(f.Close()));
                Assert.False(await f.Engine.Submit(f.Close("overlap")));
                release.SetResult(true);await Task.WhenAll(first,second);await f.Drain();
                Assert.Equal(ParentState.Closed,(await f.Parent("close")).State);
                Assert.Equal(ParentState.Closed,(await f.Parent("close-other")).State);
                Assert.Equal(8,f.Hub.Sent.Count);Assert.Equal(0,f.RemainingLots(await f.Engine.ExposureSnapshot()));
            }
        }
        [Fact] public async Task OperationalConfigurationChangesPreserveReplayIdentity()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();f.Engine.Dispose();
                f.Config.LogPath=Path.Combine(f.DirectoryPath,"changed.log");f.Config.MaxGrossOunces=1000;
                f.Engine=new ReplicatedExecutionEngine(f.Config,f.Hub,f.Store);await f.Engine.Start();f.Hub.Arm();f.Tick();
                Assert.False(await f.Engine.Submit(f.Open()));Assert.Equal(2,f.Hub.Sent.Count);
            }
        }
        [Fact] public async Task ConfigurationChangesCannotRewriteOpenPositionContracts()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();f.Engine.Dispose();f.Config.Future.Symbol="NEW-EXPIRY";
                Assert.Throws<InvalidOperationException>(()=>new ReplicatedExecutionEngine(f.Config,f.Hub,f.Store));
                f.Config.Future.Symbol="XAUUSD_FUT";f.Engine=new ReplicatedExecutionEngine(f.Config,f.Hub,f.Store);await f.Engine.Start();
            }
        }
        [Theory][InlineData("gross")][InlineData("net")][InlineData("account")][InlineData("rate")][InlineData("kill")]
        public async Task RiskLimitsPreventAdditionalLpOrders(string limit)
        {
            using(var f=new Fixture(c=>{if(limit=="gross")c.MaxGrossOunces=1;if(limit=="net")c.MaxNetOunces=.5m;if(limit=="account")c.AccountMaxOunces["client"]=1;if(limit=="rate")c.MaxOrdersPerMinute=1;}))
            {
                if(limit=="rate") {Assert.True(await f.Engine.Submit(f.Open()));await f.Drain();}
                if(limit=="kill") File.WriteAllText(f.Config.KillFile,"stop");
                Assert.False(await f.Engine.Submit(f.Open("blocked")));Assert.Equal(limit=="rate"?2:0,f.Hub.Sent.Count);
            }
        }
        [Fact] public void LiveFlagCannotEnableAnUnverifiedExecutor()
        {var c=new BridgeConfig {ExecutionMode=ExecutionMode.ReplicatedLots,Live=true};Assert.Throws<NotSupportedException>(()=>c.Validate());}
        [Fact] public async Task OfflineProtocolUsesLotsForReplicationButContractsOnWireAndBlocksUnverifiedCloseEncoding()
        {
            using(var f=new Fixture())
            {
                await f.Engine.Submit(f.Open());await f.Drain();var legs=f.Hub.Sent.Take(2).ToArray();
                var payload=FxcOrderProtocol.BuildReplicatedPair(legs,new ulong[]{101,102},"SIM-PLATFORM");
                Assert.Equal(1m,payload[0]["quantity"]);Assert.Equal(.01m,payload[1]["quantity"]);Assert.Equal("1",payload[0]["side"]);Assert.Equal("2",payload[1]["side"]);
                await f.Engine.Submit(f.Close());await f.Drain();Assert.Throws<NotSupportedException>(()=>FxcOrderProtocol.BuildMarketOrder(f.Hub.Sent[2],103,"SIM-PLATFORM"));
            }
        }
    }
}
