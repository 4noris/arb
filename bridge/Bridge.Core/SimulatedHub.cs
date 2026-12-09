using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
namespace Bridge.Core
{
    public sealed class SimulatedHub : IHubClient
    {
        public bool IsSimulation => true;
        public Func<IReadOnlyList<LegOrder>, Task> BeforeSend { get; set; }
        public bool Connected { get; private set; } = true; public DateTime UtcNow { get; set; } = new DateTime(2026, 11, 20, 10, 0, 0, DateTimeKind.Utc); public int InPacketQueue => 0; public int OutPacketQueue => 0;
        public event Action<Tick> OnPrice; public event Action<LegEvent> OnOrderEvent; public event Action OnDisconnected; public event Action<bool> OnEnabled;
        public readonly List<LegOrder> Sent = new List<LegOrder>(); public readonly List<string> Alerts = new List<string>(); public readonly List<string> Controls = new List<string>();
        public Func<LegOrder, LegEvent> Behavior { get; set; } = l => new LegEvent { Id = l.Id, FilledContracts = l.Contracts, AveragePrice = l.ExpectedPrice, Terminal = true };
        public int LatencyMs { get; set; }
        public bool Silence { get; set; }
        public decimal RejectRate { get; set; }
        public decimal FillFraction { get; set; } = 1; readonly Random random = new Random(42);
        readonly Dictionary<string, LegEvent> history = new Dictionary<string, LegEvent>(); public int Subscriptions { get; private set; }
        public void SubscribePrices() { Subscriptions++; }
        public void SubscribeOrders() { Subscriptions++; }
        public void SubscribeVariable() { Subscriptions++; }
        public async Task SendLegOrders(IReadOnlyList<LegOrder> orders) { if (!Connected) throw new InvalidOperationException("Disconnected"); if(BeforeSend!=null) await BeforeSend(orders); lock(Sent) Sent.AddRange(orders); foreach (var l in orders) { if (Silence) continue; var e = Behavior(l); if (e == null) continue; if (!l.Unwind) { if ((decimal)random.NextDouble() < RejectRate) { e.FilledContracts = 0; e.Rejected = true; } else e.FilledContracts *= FillFraction; } if (LatencyMs > 0) _ = Delayed(e); else Emit(e); } }
        async Task Delayed(LegEvent e) { await Task.Delay(LatencyMs); Emit(e); }
        public void Emit(LegEvent e) { lock (history) history[e.Id] = e; OnOrderEvent?.Invoke(e); }
        public void Tick(Tick t) { OnPrice?.Invoke(t); }
        public void Arm(bool v = true) { OnEnabled?.Invoke(v); }
        public void Disconnect() { Connected = false; OnDisconnected?.Invoke(); }
        public void Reconnect() { Connected = true; }
        public Task SetVariable(string name, bool value) { Controls.Add(name + "=" + value); return Task.CompletedTask; }
        public Task SetSymbolRuntimeSpread(string symbol, int? minSpread) { Controls.Add("spread=" + minSpread); return Task.CompletedTask; }
        public Task ChangeState(string symbol, bool enabled) { Controls.Add("state=" + enabled); return Task.CompletedTask; }
        public Task SendNotification(string message) { Alerts.Add(message); return Task.CompletedTask; }
        public Task<IReadOnlyList<LegEvent>> Reconcile(IReadOnlyList<LegOrder> orders) { lock (history) return Task.FromResult<IReadOnlyList<LegEvent>>(history.Values.Where(x => orders.Any(o => o.Id == x.Id)).ToArray()); }
        public void Dispose() { }
    }
}
