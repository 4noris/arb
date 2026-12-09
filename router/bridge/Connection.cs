using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections;
using System.Collections.Generic;
using System.Collections.Concurrent;
using System.Threading;
using System.Text;
using System.Web.Script.Serialization;
using FxCubicApi;

// Read-only SDK connection and price subscriptions. No execution/configuration writes.
public static class Connection {
    static ApiConnector Api;
    static object[] Definitions=new object[0];
    static object[] ArbitrageSources=new object[0];
    static readonly object SubscriptionGate=new object();
    static readonly List<string[]> Active=new List<string[]>();
    static readonly object DiagnosticGate=new object();
    static readonly Dictionary<string,int> PacketCounts=new Dictionary<string,int>();
    static readonly Dictionary<string,string[]> SubscriptionRequests=new Dictionary<string,string[]>();
    static readonly Dictionary<string,bool> SubscriptionResults=new Dictionary<string,bool>();
    static object LastPriceShape;
    static DateTime ClockRequestStarted;
    static readonly object ClockGate=new object();
    static readonly Dictionary<string,DateTime> ClockRequests=new Dictionary<string,DateTime>();
    static void RequestClock(ApiConnector api) {
        lock(ClockGate){if(ClockRequests.Count>=8)ClockRequests.Clear();ClockRequestStarted=DateTime.UtcNow;ClockRequests[api.GetServerTime()]=ClockRequestStarted;}
    }
    static string NormalizedTime(DateTime stamp,TimeZoneInfo zone) {
        if(stamp.Kind==DateTimeKind.Utc)return stamp.ToString("O");
        return zone==null?DateTime.SpecifyKind(stamp,DateTimeKind.Unspecified).ToString("O"):TimeZoneInfo.ConvertTimeToUtc(DateTime.SpecifyKind(stamp,DateTimeKind.Unspecified),zone).ToString("O");
    }
    static void ClockDates(ApiConnector api,object node,string path,List<object> dates) {
        if(node is DateTime){dates.Add(new {path,utc=NormalizedTime((DateTime)node,api.ServerTimeZone)});return;}
        var map=node as IJsonObject;if(map!=null)foreach(var item in map)ClockDates(api,item.Value,path+"/"+item.Key,dates);
    }
    static readonly JavaScriptSerializer Json = new JavaScriptSerializer();
    static readonly object Gate = new object();
    static readonly BlockingCollection<object> Output = new BlockingCollection<object>(4096);
    static readonly BlockingCollection<IJsonObject> ConfigInbox=new BlockingCollection<IJsonObject>(16);
    static readonly object ConfigGate=new object();
    static readonly Dictionary<string,string[]> ConfigRequests=new Dictionary<string,string[]>();
    static readonly HashSet<string> CatalogFields=new HashSet<string>{"key","settings","sources","symbols","providers","id","name","provider","symbol","provider_symbol"};
    static object CatalogProjection(object value,int depth=0) {
        if(depth>14)return null;
        var map=value as IJsonObject;
        if(map!=null) {
            var clean=new JsonObject();
            foreach(var item in map) {
                if(!CatalogFields.Contains(item.Key))continue;
                if(item.Value is IJsonObject || item.Value is IEnumerable && !(item.Value is string))clean[item.Key]=CatalogProjection(item.Value,depth+1);
                else if(item.Key=="id"||item.Key=="name"||item.Key=="provider"||item.Key=="symbol"||item.Key=="provider_symbol")clean[item.Key]=item.Value;
            }
            return clean;
        }
        var rows=value as IEnumerable;if(rows==null||value is string)return null;
        var list=new List<object>();foreach(var row in rows)list.Add(CatalogProjection(row,depth+1));return list.ToArray();
    }
    static void Receive(ApiConnector api,IJsonObject packet) {
        var command=Text(packet,"command");var type=Text(packet,"type");var action=Text(packet,"action");
        lock(DiagnosticGate) {
            var signature=command+"/"+type+"/"+action;
            if(PacketCounts.ContainsKey(signature))PacketCounts[signature]++;else if(PacketCounts.Count<32)PacketCounts[signature]=1;
            object result,status;if(SubscriptionRequests.ContainsKey(Text(packet,"uid"))&&packet.TryGetValue("result",out result)&&result is IJsonObject&&((IJsonObject)result).TryGetValue("status",out status))SubscriptionResults[Text(packet,"uid")]=Convert.ToBoolean(status);
            if(type.IndexOf("price",StringComparison.OrdinalIgnoreCase)>=0) {
                object data;packet.TryGetValue("data",out data);object first=null;var list=data as IEnumerable;
                if(list!=null&&!(data is string))foreach(var row in list){first=row;break;}
                var map=first as IJsonObject;var sample=new JsonObject();if(map!=null)foreach(var field in new[]{"provider","provider_symbol","symbol","bid","offer","ask","time"}){object value;if(map.TryGetValue(field,out value))sample[field]=value;}
                LastPriceShape=new {signature,data_type=data==null?null:data.GetType().FullName,row_type=first==null?null:first.GetType().FullName,keys=map==null?new string[0]:new List<string>(map.Keys).ToArray(),sample};
            }
        }
        Prices(api,packet);
        if(command=="gettime"&&api==Api) {
            DateTime started;bool matched;
            lock(ClockGate){var uid=Text(packet,"uid");matched=ClockRequests.TryGetValue(uid,out started);if(matched)ClockRequests.Remove(uid);}
            if(matched){var dates=new List<object>();ClockDates(api,packet,"",dates);Queue(new {type="clock",started_at=started.ToString("O"),received_at=DateTime.UtcNow.ToString("O"),dates,keys=new List<string>(packet.Keys).ToArray()});}
        }
        if(api!=Api||Text(packet,"command")!="getconfig")return;
        lock(ConfigGate)if(!ConfigRequests.ContainsKey(Text(packet,"uid")))return;
        if(!ConfigInbox.TryAdd(packet))Queue(new {type="error"});
    }
    static void ConfigWorker() {
        foreach(var packet in ConfigInbox.GetConsumingEnumerable())try {
            string[] request;lock(ConfigGate){var uid=Text(packet,"uid");if(!ConfigRequests.TryGetValue(uid,out request))continue;ConfigRequests.Remove(uid);}
            object result,config,status;var ok=packet.TryGetValue("result",out result)&&result is IJsonObject&&((IJsonObject)result).TryGetValue("status",out status)&&Convert.ToBoolean(status);
            packet.TryGetValue("config",out config);
            Queue(new {type="catalog",request_id=request[0],scope=request[1],ok,config=ok?CatalogProjection(config):null});
        }catch {Queue(new {type="error"});}
    }
    static void RequestCatalog(IJsonObject command) {
        if(Api==null||!Api.IsLoggedOn)throw new InvalidOperationException("Not logged on");
        lock(ConfigGate) {
            if(ConfigRequests.Count>32)ConfigRequests.Clear();
            foreach(var scope in new[]{"providers","symbols"})ConfigRequests[Api.GetConfig(scope)]=new[]{Text(command,"request_id"),scope};
        }
    }
    static int Overflow;
    static void Queue(object item) { if (!Output.TryAdd(item)) Interlocked.Exchange(ref Overflow,1); }
    static string Text(IJsonObject item,string key) { object value; return item.TryGetValue(key,out value) && value!=null ? value.ToString() : ""; }
    static void Stop() { if(Api==null)return; try{Api.Stop();}catch{} Api.Dispose(); Api=null; }
    static bool IsPricePacket(IJsonObject packet) {
        var action=Text(packet,"action");var type=Text(packet,"type");
        return Text(packet,"command")=="event"&&(action.Length==0||action=="update")&&(type=="providerPrices"||type=="basePrices");
    }
    static void Prices(ApiConnector api,IJsonObject packet) {
        if (Overflow!=0 || api!=Api || !IsPricePacket(packet)) return;
        var feed=Text(packet,"type"); if(feed!="providerPrices" && feed!="basePrices")return;
        object data; if(!packet.TryGetValue("data",out data))return;
        var rows=data as IEnumerable; if(rows==null)return;
        foreach(var item in rows) {
            var row=item as IJsonObject; if(row==null)continue;
            object bid,ask,time,bidSize,askSize;
            if(!row.TryGetValue("bid",out bid)||!row.TryGetValue("offer",out ask))continue;
            row.TryGetValue("time",out time);
            row.TryGetValue("bid_size",out bidSize);row.TryGetValue("offer_size",out askSize);
            if(time is DateTime)time=NormalizedTime((DateTime)time,api.ServerTimeZone);
            Queue(new {type="price",feed,provider=feed=="basePrices"?"HUB":Text(row,"provider"),symbol=Text(row,feed=="basePrices"?"symbol":"provider_symbol"),bid,ask,bid_size=bidSize,offer_size=askSize,source_time=time});
        }
    }
    static void Subscribe(ApiConnector api) {
        lock(SubscriptionGate) {
            foreach(var old in Active) api.UnsubscribeSymbol(old[0]=="base"?SubscriptionFlags.BasePrices:SubscriptionFlags.ProviderPrices,old[1],old[2]);
            Active.Clear();lock(DiagnosticGate){SubscriptionRequests.Clear();SubscriptionResults.Clear();}var unique=new HashSet<string>();
            foreach(var item in Definitions) {
                var d=item as IJsonObject;object enabled;if(d==null||!d.TryGetValue("subscribed",out enabled)||!Convert.ToBoolean(enabled))continue;
                var name=Text(d,"name");if(name.Length==0)continue;
                var baseId=api.SubscribeSymbol(SubscriptionFlags.BasePrices,name);Active.Add(new[]{"base",name,(string)null});lock(DiagnosticGate)SubscriptionRequests[baseId]=new[]{"base",name,(string)null};
                foreach(var side in new[]{"bid","ask"}) {
                    object raw;var source=d.TryGetValue(side,out raw)?raw as IJsonObject:null;if(source==null)continue;
                    var provider=Text(source,"provider");var symbol=Text(source,"symbol");
                    if(provider.Length==0||symbol.Length==0||!unique.Add(provider+"\0"+symbol))continue;
                    var providerId=api.SubscribeSymbol(SubscriptionFlags.ProviderPrices,symbol,provider);Active.Add(new[]{"provider",symbol,provider});lock(DiagnosticGate)SubscriptionRequests[providerId]=new[]{"provider",symbol,provider};
                }
            }
            foreach(var item in ArbitrageSources) {
                var source=item as IJsonObject;if(source==null)continue;
                var provider=Text(source,"provider");var symbol=Text(source,"symbol");
                if(provider.Length==0||symbol.Length==0||!unique.Add(provider+"\0"+symbol))continue;
                var id=api.SubscribeSymbol(SubscriptionFlags.ProviderPrices,symbol,provider);
                Active.Add(new[]{"provider",symbol,provider});
                lock(DiagnosticGate)SubscriptionRequests[id]=new[]{"provider",symbol,provider};
            }
        }
    }
    static void SetDefinitions(IJsonObject command) {
        object raw;var array=command.TryGetValue("synthetics",out raw)?raw as IEnumerable:null;
        var rows=new List<object>();if(array!=null)foreach(var item in array)rows.Add(item);
        var extra=command.TryGetValue("arbitrage_sources",out raw)?raw as IEnumerable:null;
        var extraRows=new List<object>();if(extra!=null)foreach(var item in extra)extraRows.Add(item);
        lock(SubscriptionGate){Definitions=rows.ToArray();ArbitrageSources=extraRows.ToArray();}
    }
    public static void Main() {
        Console.InputEncoding=new UTF8Encoding(false);Console.OutputEncoding=new UTF8Encoding(false);
        Json.MaxJsonLength=32*1024*1024;
        var configWorker=new Thread(ConfigWorker);configWorker.IsBackground=true;configWorker.Start();
        var writer=new Thread(()=>{foreach(var item in Output.GetConsumingEnumerable())lock(Gate)Console.WriteLine(Json.Serialize(item));});
        writer.IsBackground=true;writer.Start();
        string line;
        while((line=Console.ReadLine())!=null) {
            try {
                var command=Json.Deserialize<JsonObject>(line);
                if((string)command["type"]=="status") { if(Api!=null&&Api.IsLoggedOn&&(DateTime.UtcNow-ClockRequestStarted).TotalSeconds>=30)RequestClock(Api); lock(DiagnosticGate)Queue(new {type="status", connected=Api!=null && Api.IsLoggedOn && Overflow==0,diagnostics=new {packets=new Dictionary<string,int>(PacketCounts),subscriptions=new Dictionary<string,string[]>(SubscriptionRequests),results=new Dictionary<string,bool>(SubscriptionResults),last_price=LastPriceShape,server_timezone=Api==null||Api.ServerTimeZone==null?null:Api.ServerTimeZone.Id,in_queue=Api==null?0:Api.InPacketQueue,out_queue=Api==null?0:Api.OutPacketQueue}}); continue; }
                if((string)command["type"]=="catalog") {RequestCatalog(command);continue;}
                if((string)command["type"]=="subscriptions") {SetDefinitions(command);if(Api!=null&&Api.IsLoggedOn)Subscribe(Api);continue;}
                Stop();lock(SubscriptionGate)Active.Clear();SetDefinitions(command);
                if((string)command["type"]=="disconnect") { Queue(new {type="disconnected"}); continue; }
                Api=ApiConnector.Create((string)command["username"],(string)command["password"],(string)command["server"],Convert.ToInt32(command["port"]));
                Api.OnLogon += api => {lock(SubscriptionGate)Active.Clear();RequestClock(api);Subscribe(api);Queue(new {type="connected", version=api.ServerVersion});};
                Api.OnLogout += (api,message) => Queue(new {type="disconnected"});
                Api.OnError += (api,message) => Queue(new {type="error"});
                Api.OnLogError += (api,level,format,args) => Queue(new {type="error"});
                Api.OnLogException += (api,message,error) => Queue(new {type="error"});
                Api.OnJsonReceive += Receive;
                Api.Start();
            } catch { Queue(new {type="error"}); }
        }
        Stop();ConfigInbox.CompleteAdding();configWorker.Join(1000);Output.CompleteAdding();writer.Join(1000);
    }
}
