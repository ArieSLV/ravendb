using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Commands
{
    // Raises the count of cluster-wide transaction documents to the same number on every node. A higher count stays as it is, so 0 changes nothing
    public sealed class RaiseClusterTransactionCountCommand : AtomicGuardsCommand
    {
        public long Count;

        public RaiseClusterTransactionCountCommand()
        {
        }

        public RaiseClusterTransactionCountCommand(string database, long count, string uniqueRequestId) : base(database, uniqueRequestId)
        {
            Count = count;
        }

        public override unsafe void Execute(ClusterOperationContext context)
        {
            var counts = context.Transaction.InnerTransaction.ReadTree(ClusterStateMachine.TransactionCommandsCountPerDatabase);
            var current = ClusterTransactionCommand.GetPrevCount(context, counts, Database);
            if (current >= Count)
                return;

            using (ClusterTransactionCommand.GetPrefix(context, Database, out var key))
            using (counts.DirectAdd(key, sizeof(long), out var ptr))
                *(long*)ptr = Count;
        }

        public override DynamicJsonValue ToJson(JsonOperationContext context)
        {
            var json = base.ToJson(context);
            json[nameof(Count)] = Count;
            return json;
        }
    }
}
