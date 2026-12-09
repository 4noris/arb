using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Bridge.Core;
using FxCubicApi;
using Newtonsoft.Json.Linq;
namespace Bridge.Hub
{
    // Transport methods are verified against v1.4 PDF and reflected/decompiled local DLL.
    // This adapter is deliberately read-only until order ownership and wire-side semantics are confirmed.
    public sealed class FxcHubClient : IHubClient
    {
        public bool IsSimulation => false;
        readonly BridgeConfig c; readonly ApiConnector api; readonly BlockingCollection<IJsonObject> inbox = new BlockingCollection<IJsonObject>(4096);
        readonly ConcurrentDictionary<string, TaskCompletionSource<IJsonObject>> pending = new ConcurrentDictionary<string, TaskCompletionSource<IJsonObject>>(); readonly object requestGate = new object(); readonly CancellationTokenSource stop = new CancellationTokenSource(); readonly Task worker; readonly Task reconnect;
        volatile bool overflow; public bool Connected => api.IsLoggedOn && !overflow; public DateTime UtcNow => ApiConnector.GetTime().ToUniversalTime(); public int InPacketQueue => api.InPacketQueue + inbox.Count; public int OutPacketQueue => api.OutPacketQueue;
        public event Action<Tick> OnPrice; public event Action<LegEvent> OnOrderEvent { add { } remove { } } // TODO(VERIFY): cumulative provider event decoding.
        public event Action OnDisconnected; public event Action<bool> OnEnabled { add { } remove { } } // TODO(VERIFY): snapshot and update variable envelopes.
        public event Action<IJsonObject> Packet; public event Action<string> TransportError;
        public FxcHubClient(BridgeConfig config)
        {
            c = config; var user = Environment.GetEnvironmentVariable(c.UsernameEnvironment); var pass = Environment.GetEnvironmentVariable(c.PasswordEnvironment); if (string.IsNullOrWhiteSpace(c.Host) || c.Port < 1 || c.Port > 65535 || string.IsNullOrEmpty(user) || string.IsNullOrEmpty(pass)) throw new InvalidOperationException("Hub endpoint and credential environment variables required");
            api = ApiConnector.Create(user, pass, c.Host, c.Port);
            api.OnLogon += a => { try { overflow = false; SubscribePrices(); SubscribeOrders(); SubscribeVariable(); } catch (Exception e) { TransportError?.Invoke(e.GetType().Name); } };
            api.OnLogout += (a, m) => Disconnected(); api.OnError += (a, m) => TransportError?.Invoke("Hub error"); api.OnLogError += (a, l, f, args) => TransportError?.Invoke("Hub log error"); api.OnLogException += (a, m, e) => TransportError?.Invoke(e.GetType().Name);
            api.OnJsonReceive += (a, p) => { if (!inbox.TryAdd(p)) { overflow = true; OnDisconnected?.Invoke(); } };
            worker = Task.Run(() => Receive()); reconnect = Task.Run(() => Reconnect());
        }
        async Task Reconnect() { int attempts = 0; var random = new Random(); while (!stop.IsCancellationRequested) { try { if (!api.IsLoggedOn) { api.Stop(); api.Start(); attempts = Math.Min(attempts + 1, 6); } else attempts = 0; await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(60000, 1000 * (1 << attempts)) + random.Next(0, 500)), stop.Token); } catch (OperationCanceledException) { break; } catch { TransportError?.Invoke("Reconnect failed"); await Task.Delay(1000); } } }
        void Disconnected() { foreach (var p in pending.Values) p.TrySetException(new InvalidOperationException("Disconnected")); pending.Clear(); OnDisconnected?.Invoke(); }
        void Receive()
        {
            try
            {
                foreach (var p in inbox.GetConsumingEnumerable(stop.Token))
                {
                    try
                    {
                        // Always preserve command/type/action/uid for routing and diagnostics; never log credentials.
                        var command = Text(p, "command"); var type = Text(p, "type"); var action = Text(p, "action"); var uid = Text(p, "uid");
                        lock (requestGate) { TaskCompletionSource<IJsonObject> t; if (uid != null && pending.TryRemove(uid, out t)) t.TrySetResult(p); }
                        if (command == "event" && action == "update" && (type == "providerPrices" || type == "basePrices")) DecodePrices(p, type);
                        Packet?.Invoke(p);
                    }
                    catch (Exception e) { overflow = true; TransportError?.Invoke("Receive processing failed: " + e.GetType().Name); OnDisconnected?.Invoke(); }
                }
            }
            catch (OperationCanceledException) { }
        }
        static string Text(IJsonObject p, string key) { object x; return p.TryGetValue(key, out x) ? x?.ToString() : null; }
        void DecodePrices(IJsonObject p, string type)
        {
            var json = JObject.FromObject(p); foreach (var row in json["data"] ?? new JArray())
            {
                // TODO(VERIFY): source time representation in PDF is .NET ticks inside /Date(...)/, not Unix ms.
                // Until confirmed, don't fabricate a fresh timestamp from receive time: quote admission remains blocked.
                OnPrice?.Invoke(new Tick { Provider = type == "providerPrices" ? (string)row["provider"] : "HUB", Symbol = (string)(row["provider_symbol"] ?? row["symbol"]), Bid = (decimal?)row["bid"] ?? 0, Ask = (decimal?)row["offer"] ?? 0, Time = DateTime.MinValue, TradeConnected = false });
            }
        }
        public void SubscribePrices() { api.SubscribeSymbol(SubscriptionFlags.BasePrices, c.Symbol); api.SubscribeSymbol(SubscriptionFlags.ProviderPrices, c.Spot.Symbol, c.Spot.Provider); api.SubscribeSymbol(SubscriptionFlags.ProviderPrices, c.Future.Symbol, c.Future.Provider); }
        public void SubscribeOrders() { api.SubscribeEvent(SubscriptionFlags.BaseOrders | SubscriptionFlags.ProviderOrders | SubscriptionFlags.States); }
        public void SubscribeVariable() { api.SubscribeVariable("user.XAUFUT.Enabled"); }
        public Task SendLegOrders(IReadOnlyList<LegOrder> orders) { throw new NotSupportedException("TODO(VERIFY): live order side, trigger, routing, terminal/partial reports and cancellation must be certified before sending"); }
        public Task<IReadOnlyList<LegEvent>> Reconcile(IReadOnlyList<LegOrder> orders) { throw new NotSupportedException("TODO(VERIFY): QueryData replay matching and final queryresult watermark; live admission blocked"); }
        // Operational writes are also blocked in the read-only adapter. These signatures stay behind IHubClient.
        public Task SetVariable(string name, bool value) { throw new NotSupportedException("Read-only adapter"); }
        public Task SetSymbolRuntimeSpread(string symbol, int? spread) { throw new NotSupportedException("Read-only adapter"); }
        public Task ChangeState(string symbol, bool enabled) { throw new NotSupportedException("Read-only adapter"); }
        public Task SendNotification(string message) { throw new NotSupportedException("Read-only adapter"); }
        public async Task<IJsonObject> Request(Func<ApiConnector, string> send)
        {
            TaskCompletionSource<IJsonObject> t = new TaskCompletionSource<IJsonObject>(TaskCreationOptions.RunContinuationsAsynchronously); string uid;
            lock (requestGate) { if (!Connected) throw new InvalidOperationException("Not logged on"); uid = send(api); if (string.IsNullOrEmpty(uid) || !pending.TryAdd(uid, t)) throw new InvalidOperationException("Invalid request uid"); }
            try { if (await Task.WhenAny(t.Task, Task.Delay(10000)) != t.Task) throw new TimeoutException("Hub request timeout"); return await t.Task; } finally { TaskCompletionSource<IJsonObject> unused; pending.TryRemove(uid, out unused); }
        }
        public Task<IJsonObject> GetSymbolConfig() => Request(a => a.GetConfig("symbols\\XAUFUT"));
        public Task<IJsonObject> ApplySymbolConfig(IJsonObject config) { var j = JObject.FromObject(config); if ((string)j["key"]?["id"] != "XAUFUT") throw new InvalidOperationException("Only XAUFUT configuration allowed"); return Request(a => a.SetConfig(new JsonObject { ["set"] = new[] { new JsonObject { ["symbols"] = new[] { config } } } })); }
        public static int EnumSide(Side side) => (int)(side == Side.Buy ? OrderSide.Buy : OrderSide.Sell);
        public void Dispose() { stop.Cancel(); inbox.CompleteAdding(); api.Stop(); try { Task.WaitAll(new[] { worker, reconnect }, 3000); } catch (AggregateException) { } api.Dispose(); stop.Dispose(); inbox.Dispose(); }
    }
}
