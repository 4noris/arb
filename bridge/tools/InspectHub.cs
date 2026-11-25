using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Web.Script.Serialization;
using FxCubicApi;
using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
class InspectHub {
 static readonly JavaScriptSerializer Json=new JavaScriptSerializer { MaxJsonLength=16777216 };
 static readonly ManualResetEvent Done=new ManualResetEvent(false);
 static string Uid;static readonly object Gate=new object();static object Result;
 static object Shape(object item,int depth) {
  if(depth>8)return "depth limit";
  var map=item as IJsonObject;
  if(map!=null){var output=new JsonObject();foreach(var entry in map)output[entry.Key]=Shape(entry.Value,depth+1);return output;}
  var rows=item as IEnumerable;
  if(rows!=null&&!(item is string)){var result=new List<object>();foreach(var row in rows){if(result.Count==3)break;result.Add(Shape(row,depth+1));}return result;}
  return item==null?"null":item.GetType().Name;
 }
 static int Main(){
  try {
   var cfg=Json.Deserialize<JsonObject>(Console.ReadLine());
   using(var api=ApiConnector.Create((string)cfg["username"],(string)cfg["password"],(string)cfg["server"],Convert.ToInt32(cfg["port"]))) {
    api.OnLogon+=a=>{lock(Gate)Uid=a.GetConfig(null);};
    api.OnJsonReceive+=(a,packet)=>{lock(Gate){object command,uid,config;
     if(!packet.TryGetValue("command",out command)||Convert.ToString(command)!="getconfig"||!packet.TryGetValue("uid",out uid)||Convert.ToString(uid)!=Uid)return;
     if(!packet.TryGetValue("config",out config)){Result=new {error="GetConfig unavailable"};Done.Set();return;}
     var root=config as IJsonObject;
     if(root==null){Result=new {error="Unexpected config shape"};Done.Set();return;}
     var report=new JsonObject();report["sections"]=root.Keys.ToArray();
     object symbols;if(root.TryGetValue("symbols",out symbols)){
      var list=symbols as IEnumerable;if(list!=null)foreach(var item in list){var row=item as IJsonObject;object key,id;
       if(row!=null&&row.TryGetValue("key",out key)&&key is IJsonObject&&((IJsonObject)key).TryGetValue("id",out id)&&Convert.ToString(id)=="XAUFUT")report["xaufut_schema"]=Shape(row,0);
      }
     }
     foreach(var entry in root)if(entry.Key.IndexOf("synthe",StringComparison.OrdinalIgnoreCase)>=0)report[entry.Key+"_schema"]=Shape(entry.Value,0);
     Result=report;Done.Set();
    }};
    api.Start();if(!Done.WaitOne(20000)){Console.WriteLine(Json.Serialize(new {error="Inspection timeout",connected=api.IsConnected,logged_on=api.IsLoggedOn,request_sent=Uid!=null}));return 1;}
    Console.WriteLine(Json.Serialize(Result));api.Stop();return 0;
   }
  }catch{Console.WriteLine("{\"error\":\"Inspection failed\"}");return 1;}
 }
}
