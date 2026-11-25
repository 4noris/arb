using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Bridge.Core;
using Xunit;
namespace Bridge.Tests
{
    public sealed class BridgeTests
    {
        sealed class Fixture : IDisposable
        {
            public string Dir = Path.Combine(Path.GetTempPath(), "xaufut-" + Guid.NewGuid().ToString("N")); public BridgeConfig C; public SimulatedHub Hub = new SimulatedHub(); public SqliteJournal Store; public ExecutionEngine Engine;
            public Fixture() { Directory.CreateDirectory(Dir); C = new BridgeConfig { RecoveryHoldMs = 0, MaxOrdersPerMinute = 10000, MaxOpenOunces = 1000000, DbPath = Path.Combine(Dir, "test.db"), KillFile = Path.Combine(Dir, "STOP") }; Store = new SqliteJournal(C.DbPath); Engine = new ExecutionEngine(C, Hub, Store); Engine.Start().GetAwaiter().GetResult(); Hub.Arm(); Tick(); }
            public void Tick(decimal futureBid = 2999, decimal futureAsk = 3000) { Hub.Tick(new Tick { Provider = "LP1", Symbol = "XAUUSD", Bid = 3000, Ask = 3001, Time = Hub.UtcNow }); Hub.Tick(new Tick { Provider = "LP2", Symbol = "XAUUSD_FUT", Bid = futureBid, Ask = futureAsk, Time = Hub.UtcNow }); Hub.Tick(new Tick { Provider = "HUB", Symbol = "XAUFUT", Bid = futureBid, Ask = 3001, Time = Hub.UtcNow }); }
            public ParentOrder Order(string id = "p", Side side = Side.Buy) => new ParentOrder { Id = id, Account = "100", Side = side, Lots = 1, QuotedSpot = side == Side.Buy ? 3001 : 3000, QuotedFuture = side == Side.Buy ? 2999 : 3000 };
            public async Task Drain() { for (int i = 0; i < 6; i++) await Engine.Pump(); }
            public async Task<ParentRecord> Parent(string id = "p") => (await Engine.Snapshot()).Single(p => p.Order.Id == id);
            public void Dispose() { Engine.Dispose(); Hub.Dispose(); Store.Dispose(); System.Data.SQLite.SQLiteConnection.ClearAllPools(); Directory.Delete(Dir, true); }
        }
        [Fact] public void QuoteComposition() { using (var f = new Fixture()) { var q = f.Engine.Guard.Evaluate(f.Hub.UtcNow); Assert.True(q.Safe); Assert.Equal(2999, q.Bid); Assert.Equal(3001, q.Ask); } }
        [Fact] public void CrossedStaleBasisRecover() { using (var f = new Fixture()) { f.C.RecoveryHoldMs = 50; f.Tick(3002, 3003); Assert.Contains("Crossed", f.Engine.Guard.Evaluate(f.Hub.UtcNow).Reason); f.Tick(); Assert.False(f.Engine.Guard.Evaluate(f.Hub.UtcNow).Safe); f.Hub.UtcNow = f.Hub.UtcNow.AddMilliseconds(51); Assert.True(f.Engine.Guard.Evaluate(f.Hub.UtcNow).Safe); f.Hub.UtcNow = f.Hub.UtcNow.AddSeconds(5); Assert.Contains("Stale", f.Engine.Guard.Evaluate(f.Hub.UtcNow).Reason); f.C.MaxBasis = 0.1m; f.Tick(); Assert.Contains("Basis", f.Engine.Guard.Evaluate(f.Hub.UtcNow).Reason); } }
        [Theory][InlineData(Side.Buy, Side.Buy, Side.Sell)][InlineData(Side.Sell, Side.Sell, Side.Buy)] public async Task SideMappingAndBothFilled(Side parent, Side spot, Side future) { using (var f = new Fixture()) { Assert.True(await f.Engine.Submit(f.Order(side: parent))); await f.Drain(); Assert.Equal(spot, f.Hub.Sent[0].Side); Assert.Equal(future, f.Hub.Sent[1].Side); var p = await f.Parent(); Assert.Equal(ParentState.Done, p.State); Assert.Equal(parent == Side.Buy ? -2 : 0, p.ComposedPrice); Assert.Equal(100, p.MatchedOunces); } }
        [Fact] public async Task RejectionUnwinds() { using (var f = new Fixture()) { f.Hub.Behavior = l => new LegEvent { Id = l.Id, FilledContracts = l.Provider == "LP2" ? 0 : l.Contracts, Rejected = l.Provider == "LP2", AveragePrice = l.ExpectedPrice, Terminal = true }; Assert.True(await f.Engine.Submit(f.Order())); await f.Drain(); Assert.Equal(ParentState.Unwound, (await f.Parent()).State); Assert.Single(f.Hub.Sent, l => l.Unwind); Assert.NotEmpty(f.Hub.Alerts); } }
        [Fact] public async Task TimeoutThenLateFillUnwindsBoth() { using (var f = new Fixture()) { f.Hub.Behavior = l => l.Provider == "LP2" && !l.Unwind ? null : new LegEvent { Id = l.Id, FilledContracts = l.Contracts, AveragePrice = l.ExpectedPrice, Terminal = true }; await f.Engine.Submit(f.Order()); await f.Engine.Pump(); f.Hub.UtcNow = f.Hub.UtcNow.AddMilliseconds(f.C.TimeoutMs + 1); f.Tick(); await f.Drain(); Assert.Equal(ParentState.Unwound, (await f.Parent()).State); f.Hub.Emit(new LegEvent { Id = "p-1", FilledContracts = 100, AveragePrice = 2999, Terminal = true }); await f.Drain(); var p = await f.Parent(); Assert.Equal(ParentState.Unwound, p.State); Assert.Equal(2, p.Children.Count(x => x.Order.Unwind)); Assert.Equal(0, p.MatchedOunces); } }
        [Theory][InlineData(40, 100, 40, 1)][InlineData(40, 60, 40, 1)][InlineData(40, 40, 40, 0)] public async Task PartialsRetainMatched(decimal spot, decimal future, decimal matched, int unwinds) { using (var f = new Fixture()) { f.Hub.Behavior = l => new LegEvent { Id = l.Id, FilledContracts = l.Unwind ? l.Contracts : l.Provider == "LP1" ? spot : future, AveragePrice = l.ExpectedPrice, Terminal = true }; await f.Engine.Submit(f.Order()); await f.Drain(); var p = await f.Parent(); Assert.Equal(matched, p.MatchedOunces); Assert.Equal(unwinds, p.Children.Count(x => x.Order.Unwind)); Assert.Equal(ParentState.Unwound, p.State); } }
        [Fact] public async Task DuplicateAndRestartNeverResendOriginals() { using (var f = new Fixture()) { f.Hub.Silence = true; Assert.True(await f.Engine.Submit(f.Order())); Assert.False(await f.Engine.Submit(f.Order())); Assert.Equal(2, f.Hub.Sent.Count); f.Engine.Dispose(); f.Engine = new ExecutionEngine(f.C, f.Hub, f.Store); await f.Engine.Start(); f.Hub.Arm(); await f.Drain(); Assert.False(await f.Engine.Submit(f.Order())); Assert.Equal(2, f.Hub.Sent.Count); } }
        [Fact] public async Task RestartReconcilesFilledLegAndUnwinds() { using (var f = new Fixture()) { f.Hub.Behavior = l => l.Provider == "LP2" ? null : new LegEvent { Id = l.Id, FilledContracts = l.Contracts, AveragePrice = l.ExpectedPrice, Terminal = true }; await f.Engine.Submit(f.Order()); f.Engine.Dispose(); f.Engine = new ExecutionEngine(f.C, f.Hub, f.Store); await f.Engine.Start(); f.Hub.Arm(); await f.Drain(); Assert.Equal(ParentState.Unwound, (await f.Parent()).State); Assert.Equal(2, f.Hub.Sent.Count(x => !x.Unwind)); } }
        [Fact] public async Task DisconnectResubscribesAndRequiresArming() { using (var f = new Fixture()) { f.Hub.Disconnect(); Assert.False(await f.Engine.Submit(f.Order())); Assert.Empty(f.Hub.Sent); f.Hub.Reconnect(); await f.Engine.Start(); f.Tick(); Assert.False(await f.Engine.Submit(f.Order("p2"))); f.Hub.Arm(); Assert.True(await f.Engine.Submit(f.Order("p3"))); Assert.Equal(6, f.Hub.Subscriptions); } }
        [Fact] public async Task BothKillSwitchesBlockWhileInflightFinishes() { using (var f = new Fixture()) { await f.Engine.Submit(f.Order()); f.Hub.Arm(false); Assert.False(await f.Engine.Submit(f.Order("p2"))); await f.Drain(); Assert.Equal(ParentState.Done, (await f.Parent()).State); f.Hub.Arm(); File.WriteAllText(f.C.KillFile, ""); Assert.False(await f.Engine.Submit(f.Order("p3"))); } }
        [Fact] public async Task MismatchedSizeRejected() { using (var f = new Fixture()) { f.C.Future.QuantityStep = 3; Assert.False(await f.Engine.Submit(f.Order())); Assert.Empty(f.Hub.Sent); } }
        [Fact] public async Task FiftyParentsPerSecondNoCorruption() { using (var f = new Fixture()) { for (int seconds = 0; seconds < 2; seconds++) { await Task.WhenAll(Enumerable.Range(seconds * 50, 50).Select(i => f.Engine.Submit(f.Order("p" + i)))); await f.Drain(); f.Hub.UtcNow = f.Hub.UtcNow.AddSeconds(1); f.Tick(); } Assert.Equal(100, (await f.Engine.Snapshot()).Count(p => p.State == ParentState.Done)); Assert.Equal(200, f.Hub.Sent.Count); Assert.Equal(200, f.Hub.Sent.Select(x => x.Id).Distinct().Count()); } }
        [Fact] public async Task UncertainUnwindIsNotBlindlyRetried() { using (var f = new Fixture()) { f.Hub.Behavior = l => l.Unwind ? null : new LegEvent { Id = l.Id, FilledContracts = l.Provider == "LP1" ? 100 : 0, AveragePrice = l.ExpectedPrice, Rejected = l.Provider == "LP2", Terminal = true }; await f.Engine.Submit(f.Order()); await f.Drain(); f.Hub.UtcNow = f.Hub.UtcNow.AddMilliseconds(f.C.TimeoutMs + 1); f.Tick(); await f.Drain(); Assert.Equal(ParentState.UnwindFailed, (await f.Parent()).State); Assert.Single(f.Hub.Sent, l => l.Unwind); Assert.False(f.Engine.Ready); } }
        [Fact] public async Task DefinitiveRejectRetriesUnwind() { using (var f = new Fixture()) { int attempts = 0; f.Hub.Behavior = l => { bool reject = l.Unwind ? ++attempts < 2 : l.Provider == "LP2"; return new LegEvent { Id = l.Id, FilledContracts = reject ? 0 : l.Contracts, AveragePrice = l.ExpectedPrice, Rejected = reject, Terminal = true }; }; await f.Engine.Submit(f.Order()); await f.Drain(); Assert.Equal(ParentState.Unwound, (await f.Parent()).State); Assert.Equal(2, attempts); } }
        [Fact] public async Task JournalHasWriteAheadIntentBeforeSend() { using (var f = new Fixture()) { f.Hub.Behavior = l => { Assert.Contains(f.Store.Load().Single().Children, x => x.Order.Id == l.Id); Assert.Equal(ParentState.LegsSent, f.Store.Load().Single().State); return null; }; await f.Engine.Submit(f.Order()); Assert.Equal(2, f.Hub.Sent.Count); } }

        [Fact] public void LocalEnumIsVerifiedButWireRemainsUnverified() { Assert.Equal(0, Bridge.Hub.FxcHubClient.EnumSide(Side.Buy)); Assert.Equal(1, Bridge.Hub.FxcHubClient.EnumSide(Side.Sell)); Assert.Throws<NotSupportedException>(() => new Bridge.Hub.OrderStreamTrigger().Start()); Assert.Throws<NotSupportedException>(() => new Bridge.Hub.RuleCheckTrigger().Start()); }
        [Fact] public async Task UnresolvedOutcomeStaysBlockedAfterRestart() { using (var f = new Fixture()) { f.Hub.Silence = true; await f.Engine.Submit(f.Order()); f.Hub.UtcNow = f.Hub.UtcNow.AddMilliseconds(f.C.TimeoutMs + 1); f.Tick(); await f.Drain(); Assert.Equal(ParentState.BothFailed, (await f.Parent()).State); f.Engine.Dispose(); f.Engine = new ExecutionEngine(f.C, f.Hub, f.Store); await f.Engine.Start(); f.Hub.Arm(); f.Tick(); await f.Engine.Pump(); Assert.False(f.Engine.Ready); Assert.False(await f.Engine.Submit(f.Order("p2"))); Assert.Equal(2, f.Hub.Sent.Count); } }
        [Fact] public async Task PriceMismatchAndProviderStateBlock() { using (var f = new Fixture()) { f.Hub.Tick(new Tick { Provider = "HUB", Symbol = "XAUFUT", Bid = 2990, Ask = 3001, Time = f.Hub.UtcNow }); Assert.False(await f.Engine.Submit(f.Order())); Assert.Contains("mismatch", (await f.Parent()).Reason); f.Tick(); f.Hub.Tick(new Tick { Provider = "LP2", Symbol = "XAUUSD_FUT", Bid = 2999, Ask = 3000, Time = f.Hub.UtcNow, TradeConnected = false }); Assert.False(await f.Engine.Submit(f.Order("p2"))); Assert.Empty(f.Hub.Sent); } }
        [Fact] public async Task AccountAndRateLimitsBlockExtraOrders() { using (var f = new Fixture()) { f.C.AccountMaxOunces["100"] = 100; Assert.True(await f.Engine.Submit(f.Order())); await f.Drain(); Assert.False(await f.Engine.Submit(f.Order("p2"))); f.C.AccountMaxOunces.Clear(); f.C.MaxOrdersPerMinute = 1; Assert.False(await f.Engine.Submit(f.Order("p3"))); Assert.Equal(2, f.Hub.Sent.Count); } }
        [Fact] public async Task RollWindowBlocksAdmission() { using (var f = new Fixture()) { f.C.RollStartUtc = f.Hub.UtcNow.AddMinutes(-1); f.C.RollEndUtc = f.Hub.UtcNow.AddMinutes(1); Assert.False(await f.Engine.Submit(f.Order())); Assert.Contains("roll", (await f.Parent()).Reason); Assert.Empty(f.Hub.Sent); } }

        [Fact] public async Task UnequalContractSizesPreserveExactExposureAndRecovery()
        {
            using (var f = new Fixture())
            {
                f.C.Future.OuncesPerContract = 100; f.C.Future.QuantityStep = 0.01m;
                f.Hub.Behavior = l => new LegEvent { Id = l.Id, FilledContracts = l.Unwind ? l.Contracts : l.Provider == "LP1" ? 60 : 0.4m, AveragePrice = l.ExpectedPrice, Terminal = true };
                Assert.True(await f.Engine.Submit(f.Order())); await f.Drain();
                var p = await f.Parent(); Assert.Equal(40, p.MatchedOunces);
                Assert.Equal(100, f.Hub.Sent[0].Contracts); Assert.Equal(1, f.Hub.Sent[1].Contracts);
                Assert.Equal(20, Assert.Single(p.Children, x => x.Order.Unwind).Order.Contracts);
                Assert.Equal(ParentState.Unwound, p.State);
            }
        }
        [Fact] public async Task ConflictingTerminalReportLatchesReconciliation()
        {
            using (var f = new Fixture())
            {
                await f.Engine.Submit(f.Order()); await f.Drain();
                f.Hub.Emit(new LegEvent { Id = "p-0", FilledContracts = 100, AveragePrice = 3000.5m, Terminal = true });
                await f.Drain(); Assert.Equal(ParentState.UnwindFailed, (await f.Parent()).State);
                Assert.False(f.Engine.Ready); Assert.Equal(2, f.Hub.Sent.Count);
            }
        }
        [Fact] public async Task DuplicateTerminalReportsDoNotCreateExtraRecovery()
        {
            using (var f = new Fixture())
            {
                await f.Engine.Submit(f.Order()); await f.Drain();
                for (int i=0;i<100;i++) f.Hub.Emit(new LegEvent { Id = "p-0", FilledContracts = 100, AveragePrice = 3001, Terminal = true });
                await f.Drain(); Assert.Equal(ParentState.Done, (await f.Parent()).State);
                Assert.True(f.Engine.Ready); Assert.Equal(2, f.Hub.Sent.Count);
            }
        }
        [Fact] public void InvalidConfigFails() { var c = new BridgeConfig { TimeoutMs = 0 }; Assert.Throws<InvalidOperationException>(() => c.Validate()); }
    }
}
