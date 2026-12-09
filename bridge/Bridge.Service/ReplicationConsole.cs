using System;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading.Tasks;
using Bridge.Core;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;
using Serilog;
namespace Bridge.Service
{
    internal static class ReplicationConsole
    {
        static string Arg(string[] args,string name){int n=Array.IndexOf(args,name);return n>=0&&n+1<args.Length?args[n+1]:null;}
        public static async Task<int> Run(BridgeConfig c,string[] args)
        {
            bool paper=args.Contains("--paper"),once=args.Contains("--once");
            string scenario=Arg(args,"--scenario")??"filled";
            if(!new[]{"filled","reject-lp2","partial-lp2","timeout-lp2","reject-close-lp2"}.Contains(scenario)) throw new ArgumentException("Unknown simulated scenario");
            if(Arg(args,"--journal")!=null) c.DbPath=Arg(args,"--journal");
            var input=Arg(args,"--input");
            var orders=input==null?Array.Empty<ParentOrder>():JsonConvert.DeserializeObject<ParentOrder[]>(File.ReadAllText(input),new StringEnumConverter());
            using(var journal=new SqliteJournal(c.DbPath))
            using(var hub=new SimulatedHub {UtcNow=DateTime.UtcNow,Silence=!paper})
            using(var engine=new ReplicatedExecutionEngine(c,hub,journal))
            {
                hub.Behavior=leg=>
                {
                    bool opening=leg.CloseOfChildId==null&&!leg.Unwind;
                    if(opening&&leg.Provider==c.Future.Provider&&scenario=="timeout-lp2") return null;
                    bool reject=leg.Provider==c.Future.Provider&&((opening&&scenario=="reject-lp2")||(!opening&&!leg.Unwind&&scenario=="reject-close-lp2"));
                    decimal filled=reject?0:leg.Contracts;
                    if(opening&&leg.Provider==c.Future.Provider&&scenario=="partial-lp2") filled=decimal.Floor(leg.Contracts/2/leg.QuantityStep)*leg.QuantityStep;
                    return new LegEvent {Id=leg.Id,FilledContracts=filled,AveragePrice=filled>0?leg.ExpectedPrice:0,Terminal=true,Rejected=reject||filled==0};
                };
                engine.Audit=(id,message)=>Log.ForContext("ParentId",id).Information("{Transition}",message);
                await engine.Start();hub.Arm();Feed(c,hub);
                bool accepted=true;
                foreach(var order in orders)
                {
                    bool result=await engine.Submit(order);accepted&=result;
                    if(paper) for(int i=0;i<8;i++) await engine.Pump();
                }
                if(paper&&scenario=="timeout-lp2") {hub.UtcNow=hub.UtcNow.AddMilliseconds(c.TimeoutMs+1);Feed(c,hub);for(int i=0;i<8;i++) await engine.Pump();}
                Func<Task<object>> report=async()=>
                {
                    var parents=await engine.Snapshot();
                    return new {mode=paper?"paper":"dry-run",execution_mode="ReplicatedLots",live_supported=false,client_confirmed=false,scenario,
                        quote=engine.Pricing.Snapshot(hub.UtcNow),sends=engine.Sends,reports=engine.Reports,recovery_orders=engine.RecoveryOrders,
                        unresolved_children=parents.Sum(p=>p.Children.Count(x=>!x.Terminal)),alerts=hub.Alerts.ToArray(),positions=await engine.ExposureSnapshot(),parents};
                };
                if(once)
                {
                    string json=JsonConvert.SerializeObject(await report(),Formatting.Indented,new StringEnumConverter());
                    string path=Arg(args,"--report")??Path.ChangeExtension(c.DbPath,"report.json");
                    Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path)));File.WriteAllText(path,json);
                    Console.WriteLine((paper?"PAPER":"DRY RUN")+": simulated only; no Hub connection, client confirmation or live orders. Report: "+Path.GetFullPath(path));
                    var parents=await engine.Snapshot();
                    if(!accepted) return 2;
                    if(paper&&parents.Any(p=>p.Children.Any(x=>!x.Terminal)||p.State==ParentState.CloseFailed||p.State==ParentState.UnwindFailed)) return 2;
                    return 0;
                }
                using(var http=new HttpListener())
                {
                    http.Prefixes.Add(c.HealthPrefix);http.Start();
                    bool stopping=false;ConsoleCancelEventHandler cancel=(s,e)=>{e.Cancel=true;stopping=true;http.Stop();};Console.CancelKeyPress+=cancel;
                    Console.WriteLine("ReplicatedLots "+(paper?"PAPER":"DRY RUN")+"; simulated quotes only; "+c.HealthPrefix);
                    var requests=Task.Run(async()=>
                    {
                        while(!stopping)
                        {
                            HttpListenerContext context;
                            try {context=await http.GetContextAsync();}catch(HttpListenerException){break;}catch(ObjectDisposedException){break;}
                            var path=context.Request.Url.AbsolutePath;
                            context.Response.StatusCode=path=="/health"?(engine.Ready?200:503):new[]{"/metrics","/executions","/positions"}.Contains(path)?200:404;
                            context.Response.ContentType="application/json";
                            object body=path=="/positions"?await engine.ExposureSnapshot():path=="/health"?(object)new {ready=engine.Ready,mode=paper?"paper":"dry-run",live_supported=false}:await report();
                            byte[] bytes=Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(body,new StringEnumConverter()));
                            try {await context.Response.OutputStream.WriteAsync(bytes,0,bytes.Length);}catch(HttpListenerException){}finally{context.Response.Close();}
                        }
                    });
                    try {while(!stopping){hub.UtcNow=DateTime.UtcNow;Feed(c,hub);await engine.Pump();await Task.Delay(20);}}
                    finally {stopping=true;http.Stop();await requests;Console.CancelKeyPress-=cancel;}
                }
            }
            return 0;
        }
        static void Feed(BridgeConfig c,SimulatedHub hub)
        {
            // Artificial quote fixture, never connected to the real pricing path.
            hub.Tick(new Tick {Provider=c.Spot.Provider,Symbol=c.Spot.Symbol,Bid=3000,Ask=3001,Time=hub.UtcNow});
            hub.Tick(new Tick {Provider=c.Future.Provider,Symbol=c.Future.Symbol,Bid=2999,Ask=3000,Time=hub.UtcNow});
        }
    }
}
