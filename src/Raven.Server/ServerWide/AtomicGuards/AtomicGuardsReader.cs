using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client;
using Raven.Client.Util;
using Raven.Server.Documents;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow;
using Sparrow.Json;
using Voron;
using Voron.Data.Tables;

namespace Raven.Server.ServerWide.AtomicGuards
{
    // Reads the guards, the documents and the count of one database from the storage of this node only
    public sealed class AtomicGuardsReader
    {
        private readonly ServerStore _server;
        private readonly string _database;
        private readonly string _storagePrefix;

        public AtomicGuardsReader(ServerStore server, string database)
        {
            _server = server;
            _database = database;
            _storagePrefix = CompareExchangeKey.GetStorageKey(database, Constants.CompareExchange.RvnAtomicPrefix);
        }

        // The bytes of the storage are the same on all nodes, because every node executed the same command
        public unsafe AtomicGuardsPageHash ReadPageHash(string after, int take)
        {
            var page = new AtomicGuardsPageHash();
            using (_server.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            using (Slice.From(context.Allocator, _storagePrefix, out var prefix))
            using (Slice.From(context.Allocator, _storagePrefix + after, out var startAfter))
            {
                ulong hash = 0;
                foreach (var (key, row) in OpenGuards(context).SeekByPrimaryKeyPrefix(prefix, startAfter, skip: 0))
                {
                    hash = Hashing.XXHash64.Calculate(row.Reader.Pointer, row.Reader.Size, seed: hash);
                    page.Count++;
                    if (page.Count == take)
                    {
                        page.LastKey = key.ToString().Substring(_storagePrefix.Length);
                        break;
                    }
                }

                page.Hash = (long)hash;
            }

            return page;
        }

        // The next guards in the order of their keys
        public AtomicGuardsAnswer ReadPage(string after, int take)
        {
            var answer = new AtomicGuardsAnswer();
            using (_server.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            using (Slice.From(context.Allocator, _storagePrefix, out var prefix))
            using (Slice.From(context.Allocator, _storagePrefix + after, out var startAfter))
            {
                answer.Index = _server.Engine.GetLastCommitIndex(context);
                foreach (var (key, row) in OpenGuards(context).SeekByPrimaryKeyPrefix(prefix, startAfter, skip: 0).Take(take))
                    answer.Guards.Add(ReadGuard(context, key.ToString(), row.Reader));
            }

            return answer;
        }

        // The keys of the guards that were written or deleted after one Raft index and up to another. Whole transactions, because all guards of one have the same index
        public AtomicGuardKeys ReadChangedKeys(long from, long to)
        {
            var result = new AtomicGuardKeys();
            using (_server.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            {
#pragma warning disable CS0618 // for databases without shards
                var written = _server.Cluster.GetCompareExchangeFromPrefix(context, _database, from + 1, long.MaxValue).Select(x => (x.Key, x.Index));
                var deleted = _server.Cluster.GetCompareExchangeTombstonesByKey(context, _database, from + 1);
#pragma warning restore CS0618
                AddKeys(written);
                AddKeys(deleted);
            }

            return result;

            void AddKeys(IEnumerable<(CompareExchangeKey Key, long Index)> changes)
            {
                foreach (var (key, index) in changes)
                {
                    if (index > to)
                        return;

                    if (ClusterWideTransactionHelper.IsAtomicGuardKey(key.Key, out var id))
                        result.Keys.Add(id);
                }
            }
        }

        // The given guards, and their documents if this node has the database
        public async Task<AtomicGuardsAnswer> ReadKeysAsync(List<string> keys)
        {
            var answer = ReadGuards(keys);
            var database = await GetDatabaseAsync();
            if (database == null)
                return answer;

            // The documents of the transactions that the guards already show
            await database.ClusterWideTransactionIndexWaiter.WaitAsync(ReadLastAcceptedTransaction(), _server.Engine.OperationTimeout);
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (context.OpenReadTransaction())
            {
                foreach (var key in keys)
                {
                    using (var document = database.DocumentsStorage.Get(context, key))
                    {
                        if (document != null)
                            answer.Documents.Add(DescribeAsGuard(key, document, database.ClusterTransactionId));
                    }
                }
            }

            return answer;
        }

        public async Task<ClusterTransactionCount> ReadCountAsync()
        {
            var count = new ClusterTransactionCount { LastAccepted = ReadLastAcceptedTransaction() };
            using (_server.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            {
                var counts = context.Transaction.InnerTransaction.ReadTree(ClusterStateMachine.TransactionCommandsCountPerDatabase);
                count.Count = ClusterTransactionCommand.GetPrevCount(context, counts, _database);
            }

            var database = await GetDatabaseAsync();
            if (database == null)
                return count;

            count.LastWritten = database.ClusterWideTransactionIndexWaiter.LastIndex;
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (context.OpenReadTransaction())
            {
                var changeVector = DocumentsStorage.GetDatabaseChangeVector(context);
                count.HighestInDocuments = ChangeVectorUtils.GetEtagById(changeVector, database.DatabaseGroupId);
            }

            return count;
        }

        private AtomicGuardsAnswer ReadGuards(List<string> keys)
        {
            var answer = new AtomicGuardsAnswer();
            using (_server.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            {
                answer.Index = _server.Engine.GetLastCommitIndex(context);
                var guards = OpenGuards(context);
                foreach (var key in keys)
                {
                    var storageKey = _storagePrefix + key;
                    using (Slice.From(context.Allocator, storageKey, out var slice))
                    {
                        if (guards.ReadByKey(slice, out var reader))
                            answer.Guards.Add(ReadGuard(context, storageKey, reader));
                    }
                }
            }

            return answer;
        }

        // A node keeps the transactions that it accepted in the order in which it writes them to the documents
        private unsafe long ReadLastAcceptedTransaction()
        {
            using (_server.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            using (ClusterTransactionCommand.GetPrefix(context, _database, out var prefix))
            using (ClusterTransactionCommand.GetPrefix(context, _database, out var end, long.MaxValue))
            {
                var transactions = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);
                if (transactions.SeekOneBackwardByPrimaryKeyPrefix(prefix, end, out var reader) == false)
                    return 0;

                return *(long*)reader.Read((int)ClusterTransactionCommand.TransactionCommandsColumn.RaftIndex, out _);
            }
        }

        private async Task<DocumentDatabase> GetDatabaseAsync()
        {
            var topology = _server.LoadDatabaseTopology(_database);
            if (topology.RelevantFor(_server.NodeTag) == false)
                return null;

            return await _server.DatabasesLandlord.TryGetOrCreateResourceStore(_database);
        }

        private static Table OpenGuards(ClusterOperationContext context)
        {
            return context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.CompareExchangeSchema, ClusterStateMachine.CompareExchange);
        }

        private AtomicGuard ReadGuard(ClusterOperationContext context, string storageKey, TableValueReader reader)
        {
            var guard = new AtomicGuard
            {
                Key = storageKey.Substring(_storagePrefix.Length),
                Index = ClusterStateMachine.ReadCompareExchangeOrTombstoneIndex(reader)
            };

            var value = ClusterStateMachine.ReadCompareExchangeValue(context, reader);
            if (value.TryGet(Constants.CompareExchange.ObjectFieldName, out BlittableJsonReaderObject content))
                content.TryGet("Id", out guard.Id);

            guard.Expires = ReadExpires(value);
            return guard;
        }

        private static AtomicGuard DescribeAsGuard(string key, Document document, string clusterTransactionId)
        {
            return new AtomicGuard
            {
                Key = key,
                Id = document.Id,
                Index = ChangeVectorUtils.GetEtagById(document.ChangeVector, clusterTransactionId),
                Expires = ReadExpires(document.Data)
            };
        }

        private static string ReadExpires(BlittableJsonReaderObject json)
        {
            if (json.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false)
                return null;

            metadata.TryGet(Constants.Documents.Metadata.Expires, out string expires);
            return expires;
        }
    }
}
