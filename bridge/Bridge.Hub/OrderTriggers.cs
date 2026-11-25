using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using Bridge.Core;
namespace Bridge.Hub
{
    public sealed class OrderStreamTrigger : IOrderTrigger
    {
        public event Action<ParentOrder> OnParent { add { } remove { } }
        public void Start() { throw new NotSupportedException("TODO(VERIFY): BaseOrders is observational, not confirmed exclusive execution ownership. Confirm no-route and client completion before enabling."); }
    }
    public sealed class RuleCheckTrigger : IOrderTrigger
    {
        public event Action<ParentOrder> OnParent { add { } remove { } }
        public void Start() { throw new NotSupportedException("TODO(VERIFY): OnOrderCheck is a synchronous rule predicate, not an asynchronous execution takeover. Confirm handler ownership, timeout and completion semantics."); }
    }
}