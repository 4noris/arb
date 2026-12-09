using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Generic;
using System.Linq;
using Bridge.Core;
namespace Bridge.Hub
{
    // Offline payload construction only. No ownership, completion or fill semantics are inferred.
    // Evidence: official ApiTester/MainForm.cs:291-319 and API v1.4 section 4.11.
    public static class FxcOrderProtocol
    {
        public static string WireSide(Side side)
        {
            if (side == Side.Buy) return "1";
            if (side == Side.Sell) return "2";
            throw new ArgumentOutOfRangeException(nameof(side));
        }
        public static IJsonObject BuildMarketOrder(LegOrder leg, ulong persistentOrderId, string platformId)
        {
            if (leg == null) throw new ArgumentNullException(nameof(leg));
            if(leg.CloseOfChildId!=null) throw new NotSupportedException("Position-targeted FxCubic closing semantics are unverified; no net reversal fallback is allowed");
            if (persistentOrderId == 0 || string.IsNullOrWhiteSpace(platformId) ||
                string.IsNullOrWhiteSpace(leg.Id) || string.IsNullOrWhiteSpace(leg.ParentId) ||
                string.IsNullOrWhiteSpace(leg.Account) || string.IsNullOrWhiteSpace(leg.Provider) ||
                string.IsNullOrWhiteSpace(leg.Symbol) || leg.Contracts <= 0)
                throw new ArgumentException("Explicit platform, durable identity, account, provider, symbol and positive contracts required");
            return new JsonObject
            {
                ["platformid"] = platformId, ["source"] = "XAUFUTBridge", ["orderid"] = persistentOrderId,
                ["positionmode"] = (int)PositionMode.Net, ["accountmode"] = (int)PositionAccountMode.Global,
                ["command"] = 1, ["account"] = leg.Account, ["subaccount"] = 0, ["subgroup"] = 0,
                ["symbol"] = leg.Symbol, ["provider"] = leg.Provider, ["side"] = WireSide(leg.Side),
                ["price"] = 0m, ["quantity"] = leg.Contracts, ["ordertype"] = "1", ["expire"] = 0,
                ["comment"] = leg.Id
            };
        }
        public static IJsonObject[] BuildPair(IReadOnlyList<LegOrder> legs, IReadOnlyList<ulong> durableIds, string platformId)
        {
            if (legs == null || durableIds == null || legs.Count != 2 || durableIds.Count != 2 ||
                legs.Any(x => x == null || x.Unwind) || durableIds[0] == durableIds[1] ||
                legs[0].Id == legs[1].Id || legs[0].ParentId != legs[1].ParentId ||
                legs[0].Account != legs[1].Account || legs[0].Side == legs[1].Side ||
                legs.Any(x => x.OuncesPerContract <= 0) ||
                legs[0].Contracts * legs[0].OuncesPerContract != legs[1].Contracts * legs[1].OuncesPerContract)
                throw new ArgumentException("Two distinct opposing children with identical parent, account and exact exposure required");
            return new[] { BuildMarketOrder(legs[0], durableIds[0], platformId), BuildMarketOrder(legs[1], durableIds[1], platformId) };
        }
        // A request acknowledgement is NOT replay completion. Do not pass it to ExecutionEngine.Start.
        public static IJsonObject[] BuildReplicatedPair(IReadOnlyList<LegOrder> legs,IReadOnlyList<ulong> durableIds,string platformId)
        {
            if(legs==null||durableIds==null||legs.Count!=2||durableIds.Count!=2||durableIds[0]==durableIds[1]||
               legs.Any(x=>x==null||x.Unwind||x.CloseOfChildId!=null||x.Lots<=0||x.OuncesPerLot<=0||x.OuncesPerContract<=0||x.QuantityStep<=0)||
               legs[0].Id==legs[1].Id||legs[0].Provider==legs[1].Provider||legs[0].ParentId!=legs[1].ParentId||legs[0].Account!=legs[1].Account||legs[0].Side==legs[1].Side||legs[0].Lots!=legs[1].Lots||
               legs.Any(x=>x.Contracts*x.OuncesPerContract!=x.Lots*x.OuncesPerLot||x.Contracts%x.QuantityStep!=0))
                throw new ArgumentException("Two opposing equal-lot children with exact LP contract conversion required");
            return new[]{BuildMarketOrder(legs[0],durableIds[0],platformId),BuildMarketOrder(legs[1],durableIds[1],platformId)};
        }
        public static IJsonObject FullOrderReplayRequest() => new JsonObject
        {
            ["type"] = "orders", ["updatestamp"] = DateTime.MinValue
        };
    }
}
