using System;
using Bridge.Core;
using Bridge.Hub;
using Xunit;
namespace Bridge.Tests
{
    public sealed class FxcProtocolTests
    {
        static LegOrder Leg(string id, Side side, decimal contracts, decimal size) => new LegOrder
        { Id=id, ParentId="parent", Account="100000", Provider=id, Symbol="XAUUSD", Side=side, Contracts=contracts, OuncesPerContract=size };
        [Fact] public void OfficialWireSidesDifferFromSdkEnum()
        {
            Assert.Equal("1", FxcOrderProtocol.WireSide(Side.Buy)); Assert.Equal("2", FxcOrderProtocol.WireSide(Side.Sell));
            Assert.Throws<ArgumentOutOfRangeException>(()=>FxcOrderProtocol.WireSide((Side)99));
        }
        [Fact] public void PairUsesContractsAndExplicitProviders()
        {
            var rows=FxcOrderProtocol.BuildPair(new[]{Leg("spot",Side.Buy,100,1),Leg("future",Side.Sell,1,100)},new ulong[]{101,102},"MT51");
            Assert.Equal(100m,rows[0]["quantity"]); Assert.Equal(1m,rows[1]["quantity"]);
            Assert.Equal("spot",rows[0]["provider"]); Assert.Equal("future",rows[1]["provider"]);
            Assert.Equal("1",rows[0]["side"]); Assert.Equal("2",rows[1]["side"]);
            Assert.Equal(101UL,rows[0]["orderid"]); Assert.Equal(1,rows[0]["command"]);
            Assert.Equal("1",rows[0]["ordertype"]);
        }
        [Fact] public void InvalidIdentityAndExposureAreRejected()
        {
            var legs=new[]{Leg("spot",Side.Buy,100,1),Leg("future",Side.Sell,1,100)};
            Assert.Throws<ArgumentException>(()=>FxcOrderProtocol.BuildPair(legs,new ulong[]{1,1},"MT51"));
            Assert.Throws<ArgumentException>(()=>FxcOrderProtocol.BuildPair(legs,new ulong[]{1,2},""));
            legs[1].Contracts=2;
            Assert.Throws<ArgumentException>(()=>FxcOrderProtocol.BuildPair(legs,new ulong[]{1,2},"MT51"));
        }
        [Fact] public void FullReplayStartsFromBeginning()
        {
            var request=FxcOrderProtocol.FullOrderReplayRequest();
            Assert.Equal("orders",request["type"]); Assert.Equal(DateTime.MinValue,request["updatestamp"]);
        }
    }
}
