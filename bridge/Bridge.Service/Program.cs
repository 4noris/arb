using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.IO;
using System.Linq;
using System.Net;
using System.ServiceProcess;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Bridge.Core;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;
using Serilog;
using Serilog.Formatting.Compact;
namespace Bridge.Service
{
    static class Program
    {
        static int Main(string[] args)
        {
            try
            {
                if (args.Contains("--help")) { Console.WriteLine("Bridge.Service [--config path] [--console] [--paper | --dry-run] [--input orders.json] [--once]. ReplicatedLots config additionally supports --scenario filled|reject-lp2|partial-lp2|timeout-lp2|reject-close-lp2 --journal path --report path --log path. Live mode remains blocked pending verification."); return 0; }
                var c = BridgeConfig.Load(Value(args, "--config") ?? "appsettings.json");
                if (args.Contains("--live")) { if (!c.Live) throw new InvalidOperationException("Live requires live=true AND --live"); throw new NotSupportedException("Live blocked: see docs/OPEN_QUESTIONS.md. No orders sent."); }
                if (args.Contains("--paper") && args.Contains("--dry-run")) throw new InvalidOperationException("Choose paper or dry-run");
                if(Value(args,"--log")!=null) c.LogPath=Value(args,"--log");
                Log.Logger = new LoggerConfiguration().Enrich.WithProperty("mode", args.Contains("--paper") ? "paper" : "dry-run").WriteTo.File(new CompactJsonFormatter(), c.LogPath, rollingInterval: RollingInterval.Day).CreateLogger();
                if(c.ExecutionMode==ExecutionMode.ReplicatedLots) return ReplicationConsole.Run(c,args).GetAwaiter().GetResult();
                if (args.Contains("--console") || Environment.UserInteractive) { using (var host = new Host(c, args)) { Console.CancelKeyPress += (s, e) => { e.Cancel = true; host.Stop(); }; host.Run().GetAwaiter().GetResult(); } }
                else ServiceBase.Run(new WindowsHost(c, args)); return 0;
            }
            catch (Exception e) { Console.Error.WriteLine(e.Message); return 1; }
            finally { Log.CloseAndFlush(); }
        }
        static string Value(string[] args, string key) { var i = Array.IndexOf(args, key); return i >= 0 && i + 1 < args.Length ? args[i + 1] : null; }
        sealed class WindowsHost : ServiceBase
        {
            readonly Host host; Task work; public WindowsHost(BridgeConfig c, string[] args) { ServiceName = "XauFutBridge"; host = new Host(c, args); }
            protected override void OnStart(string[] args) { work = host.Run(); work.ContinueWith(t => { Log.Fatal(t.Exception, "Service failed"); Environment.Exit(1); }, TaskContinuationOptions.OnlyOnFaulted); }
            protected override void OnStop() { host.Stop(); if (work != null && !work.Wait(10000)) Log.Error("Shutdown timed out; reconcile journal before restart"); host.Dispose(); }
        }
        sealed class Host : IDisposable
        {
            readonly BridgeConfig c; readonly string[] args; readonly CancellationTokenSource stop = new CancellationTokenSource(); readonly HttpListener http = new HttpListener(); ExecutionEngine engine; SimulatedHub hub; SqliteJournal journal;
            public Host(BridgeConfig config, string[] options) { c = config; args = options; }
            public void Stop() { stop.Cancel(); http.Stop(); }
            public async Task Run()
            {
                journal = new SqliteJournal(c.DbPath); hub = new SimulatedHub { UtcNow = DateTime.UtcNow, Silence = !args.Contains("--paper") }; engine = new ExecutionEngine(c, hub, journal) { Audit = (id, m) => Log.ForContext("ParentId", id).Information("{Message}", m) };
                await engine.Start(); hub.Arm(); Feed(); await engine.Pump(); http.Prefixes.Add(c.HealthPrefix); http.Start(); var health = Health();
                Console.WriteLine("XAUFUT " + (args.Contains("--paper") ? "PAPER" : "DRY RUN") + "; health " + c.HealthPrefix + "health; no Hub execution connection.");
                var input = Value(args, "--input"); ParentOrder[] orders = input == null ? new ParentOrder[0] : JsonConvert.DeserializeObject<ParentOrder[]>(File.ReadAllText(input), new StringEnumConverter()); bool submitted = false; var deadline = DateTime.UtcNow.AddMilliseconds(c.RecoveryHoldMs + c.TimeoutMs * 4 + 2000);
                try
                {
                    while (!stop.IsCancellationRequested)
                    {
                        hub.UtcNow = DateTime.UtcNow; Feed(); await engine.Pump(); if (!submitted && engine.Ready) { foreach (var p in orders) { bool accepted = await engine.Submit(p); Log.ForContext("ParentId", p.Id).Information("Admission {Accepted}", accepted); } submitted = true; }
                        if (args.Contains("--once") && submitted && (await engine.Snapshot()).All(p => p.Terminal)) break;
                        if (args.Contains("--once") && DateTime.UtcNow > deadline) throw new InvalidOperationException("Paper/dry-run did not reach safe completion; inspect journal and guard");
                        await Task.Delay(10, stop.Token);
                    }
                }
                catch (OperationCanceledException) { }
                finally { stop.Cancel(); http.Stop(); try { await health; } catch (HttpListenerException) { } catch (ObjectDisposedException) { } var outstanding = (await engine.Snapshot()).Count(p => !p.Terminal); if (outstanding > 0) Log.Error("Shutdown with {Outstanding} parents requiring reconciliation", outstanding); }
            }
            void Feed()
            {// Deliberately artificial uncrossed prices; never represent these as live market data.
                hub.Tick(new Tick { Provider = c.Spot.Provider, Symbol = c.Spot.Symbol, Bid = 3000, Ask = 3001, Time = hub.UtcNow }); hub.Tick(new Tick { Provider = c.Future.Provider, Symbol = c.Future.Symbol, Bid = 2999, Ask = 3000, Time = hub.UtcNow }); hub.Tick(new Tick { Provider = "HUB", Symbol = c.Symbol, Bid = 2999, Ask = 3001, Time = hub.UtcNow });
            }
            async Task Health()
            {
                while (!stop.IsCancellationRequested)
                {
                    HttpListenerContext context; try { context = await http.GetContextAsync(); } catch (HttpListenerException) { break; } catch (ObjectDisposedException) { break; }
                    var metrics = context.Request.Url.AbsolutePath == "/metrics"; var health = context.Request.Url.AbsolutePath == "/health"; var executions = context.Request.Url.AbsolutePath == "/executions"; context.Response.StatusCode = metrics || executions ? 200 : health ? (engine.Ready ? 200 : 503) : 404;
                    context.Response.ContentType = metrics ? "text/plain; version=0.0.4" : "application/json";
                    var body = metrics ? $"bridge_parents_accepted_total {engine.Accepted}\nbridge_guard_trips_total {engine.GuardTrips}\nbridge_unwinds_total {engine.Unwinds}\nbridge_execution_reports_total {engine.ExecutionReports}\nbridge_duplicate_reports_total {engine.DuplicateReports}\nbridge_conflicting_reports_total {engine.ConflictingReports}\nbridge_pending_reports {engine.PendingReports}\nbridge_in_packet_queue {hub.InPacketQueue}\nbridge_out_packet_queue {hub.OutPacketQueue}\nbridge_ready {(engine.Ready ? 1 : 0)}\n" : executions ? JsonConvert.SerializeObject(new { mode = args.Contains("--paper") ? "paper" : "dry-run", liveSupported = false, parents = await engine.Snapshot() }) : JsonConvert.SerializeObject(new { ready = engine.Ready, mode = args.Contains("--paper") ? "paper" : "dry-run", guard = engine.GuardStatus, admissionReason = engine.AdmissionReason, liveSupported = false }); var bytes = Encoding.UTF8.GetBytes(body); try { await context.Response.OutputStream.WriteAsync(bytes, 0, bytes.Length); } catch (HttpListenerException) { } finally { context.Response.Close(); }
                }
            }
            public void Dispose() { Stop(); engine?.Dispose(); hub?.Dispose(); journal?.Dispose(); http.Close(); stop.Dispose(); }
        }
    }
}
