using System.Collections.Generic;
using Raven.Client.Util;
using Raven.Server.ServerWide.AtomicGuards;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Voron;
using Voron.Data.Tables;

namespace Raven.Server.ServerWide.Commands
{
    // Writes the same guards on every node, also where they are missing
    public sealed class SetAtomicGuardsCommand : AtomicGuardsCommand
    {
        // The guards were chosen from what the nodes held at this Raft index
        public long ReadIndex;

        public List<AtomicGuard> Guards;

        public SetAtomicGuardsCommand()
        {
        }

        public SetAtomicGuardsCommand(string database, long readIndex, List<AtomicGuard> guards, string uniqueRequestId) : base(database, uniqueRequestId)
        {
            ReadIndex = readIndex;
            Guards = guards;
        }

        public override void Execute(ClusterOperationContext context)
        {
            var transaction = context.Transaction.InnerTransaction;
            var guards = transaction.OpenTable(ClusterStateMachine.CompareExchangeSchema, ClusterStateMachine.CompareExchange);
            var tombstones = transaction.OpenTable(ClusterStateMachine.CompareExchangeTombstoneSchema, ClusterStateMachine.CompareExchangeTombstones);

            foreach (var guard in Guards)
            {
                var name = ClusterWideTransactionHelper.GetAtomicGuardKey(guard.Key);
                var storageKey = CompareExchangeKey.GetStorageKey(Database, name);

                // A transaction that was already in the Raft log wrote or deleted this guard. It is newer than the choice
                if (IsNewer(context, guards, storageKey) || IsNewer(context, tombstones, storageKey))
                    continue;

                var value = guard.ToCompareExchangeValue(context);
                var put = new AddOrUpdateCompareExchangeCommand(Database, name, value, index: 0, context, uniqueRequestId: null, fromBackup: true); // overwrites any index
                put.Execute(context, guards, guard.Index);
            }
        }

        private bool IsNewer(ClusterOperationContext context, Table table, string storageKey)
        {
            using (Slice.From(context.Allocator, storageKey, out var key))
            {
                if (table.ReadByKey(key, out var reader) == false)
                    return false;

                return ClusterStateMachine.ReadCompareExchangeOrTombstoneIndex(reader) > ReadIndex;
            }
        }

        public override DynamicJsonValue ToJson(JsonOperationContext context)
        {
            var json = base.ToJson(context);
            json[nameof(ReadIndex)] = ReadIndex;
            json[nameof(Guards)] = new DynamicJsonArray(Guards);
            return json;
        }
    }
}
