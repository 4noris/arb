using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Bridge.Core;
using Bridge.Hub;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
namespace HubConfigApplier
{
    static class Program
    {
        static int Main(string[] args) { try { return Run(args).GetAwaiter().GetResult(); } catch (Exception e) { Console.Error.WriteLine(e.Message); return 1; } }
        static async Task<int> Run(string[] args)
        {
            if (args.Length < 2) { Console.WriteLine("HubConfigApplier <appsettings.json> <desired-symbol.json> [--apply]"); return 1; }
            var c = BridgeConfig.Load(args[0]); var desired = JObject.Parse(File.ReadAllText(args[1])); if ((string)desired["key"]?["id"] != "XAUFUT") throw new InvalidOperationException("Desired symbol must be XAUFUT");
            // TODO(VERIFY): confirm source priority direction and side exclusion in a staging Hub before --apply.
            using (var hub = new FxcHubClient(c))
            {
                var deadline = DateTime.UtcNow.AddSeconds(20); while (!hub.Connected && DateTime.UtcNow < deadline) await Task.Delay(100); var response = JObject.FromObject(await hub.GetSymbolConfig()); if ((bool?)response["result"]?["status"] != true) throw new InvalidOperationException("GetConfig rejected"); var current = response["config"] as JObject; if (current == null || (string)current["key"]?["id"] != "XAUFUT") throw new InvalidOperationException("Unexpected config scope");
                Console.WriteLine("CURRENT\n" + current + "\nDESIRED\n" + desired); Diff(current, desired, "");
                if (!args.Contains("--apply")) { Console.WriteLine("Dry run: no SetConfig sent."); return 0; }
                var backup = Path.Combine("backups", "XAUFUT-" + DateTime.UtcNow.ToString("yyyyMMddTHHmmssfffffff") + ".json"); Directory.CreateDirectory("backups"); using (var file = new FileStream(backup, FileMode.CreateNew, FileAccess.Write, FileShare.None)) { var bytes = System.Text.Encoding.UTF8.GetBytes(current.ToString()); file.Write(bytes, 0, bytes.Length); file.Flush(true); }
                Console.WriteLine("Backup: " + Path.GetFullPath(backup));
                var result = JObject.FromObject(await hub.ApplySymbolConfig(desired.ToObject<JsonObject>())); if ((bool?)result["result"]?["status"] != true) throw new InvalidOperationException("SetConfig not acknowledged; inspect backup and Hub");
                var readback = JObject.FromObject(await hub.GetSymbolConfig()); Console.WriteLine("READBACK\n" + readback["config"]); return 0;
            }
        }
        static void Diff(JToken before, JToken after, string path) { if (JToken.DeepEquals(before, after)) return; if (before is JObject b && after is JObject a) { foreach (var key in b.Properties().Select(p => p.Name).Union(a.Properties().Select(p => p.Name))) Diff(b[key], a[key], path + "/" + key); } else Console.WriteLine(path + ": " + (before?.ToString(Formatting.None) ?? "<missing>") + " -> " + (after?.ToString(Formatting.None) ?? "<missing>")); }
    }
}