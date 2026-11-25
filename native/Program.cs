using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Threading;
using System.Web.Script.Serialization;
using MetaQuotes.MT5CommonAPI;
using MetaQuotes.MT5GatewayAPI;

namespace FxCNative
{
    public class Quote
    {
        public string symbol { get; set; }
        public string id { get; set; }
        public double bid { get; set; }
        public double ask { get; set; }
        public long datetime_msc { get; set; }
        public int valid_for_ms { get; set; }
        public bool Valid(long elapsed)
        {
            return !String.IsNullOrWhiteSpace(symbol) && symbol.Length<=31 &&
                !String.IsNullOrEmpty(id) && bid>0 && ask>bid &&
                !Double.IsInfinity(bid) && !Double.IsInfinity(ask) &&
                datetime_msc>0 && elapsed<valid_for_ms;
        }
    }
    public class Batch { public Quote[] ticks { get; set; } }

    sealed class Feeder : CIMTGatewaySink
    {
        CIMTGatewayAPI gateway;
        volatile bool running=true, configured;
        int generation;
        readonly Dictionary<string,string> sent=new Dictionary<string,string>();
        readonly JavaScriptSerializer json=new JavaScriptSerializer();
        string lastState="";
        void State(string state, bool connected)
        {
            if(state==lastState)return;
            lastState=state;
            gateway.StateConnect(connected);
            gateway.LoggerOutString(connected ? EnMTLogCode.MTLogOK : EnMTLogCode.MTLogErr,state);
        }
        public override void OnGatewayConfig(ulong login,CIMTConFeeder config)
        {
            Interlocked.Increment(ref generation);
            configured=true;
        }
        public override void OnGatewayShutdown(ulong login) { running=false; }
        public override void OnGatewayStop() { running=false; }
        public override void OnServerDisconnect(string address,uint type,ulong login)
        {
            configured=false;
            Interlocked.Increment(ref generation);
        }
        public int Run(string[] args)
        {
            if(SMTGatewayAPIFactory.Initialize()!=MTRetCode.MT_RET_OK)return 1;
            try
            {
                var info=new MTGatewayInfo();
                info.version=100;
                info.module_id="FxCubicTOB";
                info.build_date="26 Nov 2026";
                info.version_api=SMTGatewayAPIFactory.GatewayAPIVersion;
                info.name_default="FxCubic TOB Feeder";
                info.copyright="FxCubic local integration";
                info.server_default="localhost";
                info.login_default="";info.password_default="";info.parameters_default="";
                info.description="Quote-only FxCubic synthetic top-of-book feed. No trade execution or DOM.";
                info.mode=MTGatewayInfo.EnModes.GATEWAY_MODE_QUOTES;
                info.fields=MTGatewayInfo.EnFields.GATEWAY_FIELD_ALL;
                MTRetCode result;
                gateway=SMTGatewayAPIFactory.CreateGateway(info,args,out result);
                // MT5 discovers modules with /description. The factory writes
                // metadata and returns OK_NONE without creating a live gateway.
                if(result==MTRetCode.MT_RET_OK_NONE)return 0;
                if(gateway==null || result!=MTRetCode.MT_RET_OK)return 2;
                if(RegisterSink()!=MTRetCode.MT_RET_OK)return 3;
                if(gateway.Start(this,null)!=MTRetCode.MT_RET_OK)return 4;
                Console.CancelKeyPress+=(s,e)=>{e.Cancel=true;running=false;};
                int seenGeneration=0;
                while(running)
                {
                    if(!configured){Thread.Sleep(100);continue;}
                    int current=Interlocked.CompareExchange(ref generation,0,0);
                    if(current!=seenGeneration){sent.Clear();seenGeneration=current;}
                    try
                    {
                        // Credentials belong to quote delivery, never discovery.
                        string token=ReadToken();
                        var watch=Stopwatch.StartNew();
                        var request=(HttpWebRequest)WebRequest.Create("http://127.0.0.1:8091/api/feeder/ticks");
                        request.Proxy=null;request.Timeout=1000;request.ReadWriteTimeout=1000;
                        request.AllowAutoRedirect=false;
                        request.Headers["Authorization"]="Bearer "+token;
                        Batch batch;
                        using(var response=request.GetResponse())
                        using(var reader=new StreamReader(response.GetResponseStream()))
                            batch=json.Deserialize<Batch>(reader.ReadToEnd());
                        if(batch==null || batch.ticks==null)throw new InvalidDataException();
                        var names=new HashSet<string>();
                        foreach(var quote in batch.ticks)
                        {
                            if(!running || !configured || current!=Interlocked.CompareExchange(ref generation,0,0))break;
                            names.Add(quote.symbol);
                            if(!quote.Valid(watch.ElapsedMilliseconds))continue;
                            string previous;
                            if(sent.TryGetValue(quote.symbol,out previous) && previous==quote.id)continue;
                            var tick=new MTTick();tick.symbol=quote.symbol;tick.bank="FxCubic";
                            tick.bid=quote.bid;tick.ask=quote.ask;
                            tick.datetime=quote.datetime_msc/1000;tick.datetime_msc=quote.datetime_msc;
                            if(gateway.SendTick(tick)!=MTRetCode.MT_RET_OK)throw new IOException();
                            sent[quote.symbol]=quote.id;
                        }
                        foreach(var name in new List<string>(sent.Keys))if(!names.Contains(name))sent.Remove(name);
                        State("Local quote source connected; server delivery requires independent verification",true);
                        Thread.Sleep(50);
                    }
                    catch(Exception)
                    {
                        sent.Clear();
                        State("Quote source unavailable or send rejected; publishing paused",false);
                        Thread.Sleep(1000);
                    }
                }
                return 0;
            }
            finally
            {
                if(gateway!=null){gateway.Stop();gateway.Release();gateway=null;}
                SMTGatewayAPIFactory.Shutdown();
            }
        }
        static string ReadToken()
        {
            string path=Environment.GetEnvironmentVariable("FXC_FEEDER_TOKEN_FILE");
            if(String.IsNullOrWhiteSpace(path))
            {
                string beside=Path.Combine(AppDomain.CurrentDomain.BaseDirectory,"native-feeder.token");
                path=File.Exists(beside) ? beside : Path.GetFullPath(Path.Combine(
                    AppDomain.CurrentDomain.BaseDirectory,"../../data/native-feeder.token"));
            }
            string token=File.ReadAllText(path).Trim();
            if(token.Length<32)throw new InvalidDataException();
            return token;
        }
    }
    static class Program
    {
        static int Main(string[] args)
        {
            if(Array.IndexOf(args,"--self-test")>=0)
            {
                var q=new Quote{symbol="TEST",id="1",bid=1,ask=2,datetime_msc=1,valid_for_ms=100};
                if(!q.Valid(99) || q.Valid(100))return 10;
                q.ask=1;if(q.Valid(0))return 11;
                q.ask=Double.PositiveInfinity;if(q.Valid(0))return 12;
                Console.WriteLine("PASS: quote validation, stale rejection and SDK assembly loading; no server connection.");
                return 0;
            }
            try
            {
                using(var feeder=new Feeder())return feeder.Run(args);
            }
            catch(Exception)
            {
                Console.Error.WriteLine("Feeder startup failed. Check SDK installation, local token file and MT5 feeder configuration.");
                return 1;
            }
        }
    }
}
