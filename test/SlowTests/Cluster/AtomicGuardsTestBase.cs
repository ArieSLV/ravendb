using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Session;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.Documents;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.AtomicGuards;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Tables;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Cluster
{
    // A cluster of 3 nodes with the database on 2 of them, and damage written straight into the storage of one node
    public abstract class AtomicGuardsTestBase : ReplicationTestBase
    {
        protected AtomicGuardsTestBase(ITestOutputHelper output) : base(output)
        {
        }

        protected const string Prefix = Constants.CompareExchange.RvnAtomicPrefix;

        // without it a request to a node that refused the transaction waits for ever
        private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(15);

        // the leader has no copy of the database
        protected async Task<(List<RavenServer> Nodes, RavenServer Leader, DocumentStore Store)> CreateAsync()
        {
            var (nodes, leader) = await CreateRaftCluster(3, watcherCluster: true);
            var store = CreateStore(leader, nodes.Where(n => n != leader).ToArray());
            return (nodes, leader, store);
        }

        protected DocumentStore CreateStore(RavenServer leader, RavenServer[] databaseNodes)
        {
            var topology = new DatabaseTopology
            {
                Members = databaseNodes.Select(n => n.ServerStore.NodeTag).ToList(),
                ReplicationFactor = databaseNodes.Length
            };
            return GetDocumentStore(new Options
            {
                Server = leader,
                ReplicationFactor = databaseNodes.Length,
                ModifyDatabaseRecord = r => r.Topology = topology,
                ModifyDocumentStore = s => s.Conventions.RequestTimeout = RequestTimeout
            });
        }

        internal static async Task<AtomicGuardsResult> RunRoundAsync(
            RavenServer server,
            string database,
            long? from = null,
            int pageSize = 128,
            int indexesInPage = 1024,
            Action<AtomicGuardsResult> onProgress = null)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
            using var nodes = new AtomicGuardsNodes(server.ServerStore, database, timeout.Token);
            var repair = new AtomicGuardsRepair(server.ServerStore, database, nodes, p => onProgress?.Invoke((AtomicGuardsResult)p), timeout.Token)
            {
                PageSize = pageSize,
                IndexesInPage = indexesInPage
            };

            if (from == null)
                await repair.CompareAllAsync();
            else
                await repair.CompareChangedAsync(from.Value);

            await nodes.ReadCountsAsync(); // the nodes answer after they applied the last command
            return repair.Result;
        }

        internal static async Task<string> AlignAsync(RavenServer server, string database, Action<AtomicGuardsResult> onProgress = null)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
            using var nodes = new AtomicGuardsNodes(server.ServerStore, database, timeout.Token);
            var repair = new AtomicGuardsRepair(server.ServerStore, database, nodes, p => onProgress?.Invoke((AtomicGuardsResult)p), timeout.Token);
            var alignment = new ClusterTransactionCountsAlignment(server.ServerStore, database, nodes, repair, timeout.Token);
            await alignment.RunAsync();
            return repair.Result.Message;
        }

        // the way of the operator: a request, then the state of the operation
        protected static async Task<JsonElement> RunOperationAsync(RavenServer server, string pathAndQuery)
        {
            using var client = new HttpClient();
            var response = await client.PostAsync($"{server.WebUrl}/admin/atomic-guards/{pathAndQuery}", null);
            response.EnsureSuccessStatusCode();
            var answer = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
            var url = $"{server.WebUrl}/operations/state?id={answer.GetProperty("OperationId").GetInt64()}";

            JsonElement state = default;
            await WaitForValueAsync(async () =>
            {
                state = JsonDocument.Parse(await client.GetStringAsync(url)).RootElement;
                return state.GetProperty("Status").GetString() != "InProgress";
            }, true, timeout: 30_000);

            Assert.Equal("Completed", state.GetProperty("Status").GetString());
            return state.GetProperty("Result");
        }

        protected static void AssertGuardsAreEqual(List<RavenServer> nodes, string database)
        {
            foreach (var node in nodes)
                Assert.Equal(Read(nodes[0], database), Read(node, database));
        }

        protected static void AssertCountsAreEqual(List<RavenServer> nodes, string database)
        {
            Assert.Single(nodes.Select(n => Count(n, database)).Distinct());
        }

        protected static async Task SendAsync(RavenServer leader, List<RavenServer> nodes, CommandBase command)
        {
            var (index, _) = await leader.ServerStore.SendToLeaderAsync(command);
            foreach (var node in nodes)
                await node.ServerStore.Cluster.WaitForIndexNotification(index, TimeSpan.FromSeconds(15));
        }

        // a client that sends everything to the given node
        protected static IDocumentStore Pinned(RavenServer node, string database)
        {
            return new DocumentStore
            {
                Urls = new[] { node.WebUrl },
                Database = database,
                Conventions = { DisableTopologyUpdates = true, DisposeCertificate = false, RequestTimeout = RequestTimeout }
            }.Initialize();
        }

        protected static IAsyncDocumentSession OpenClusterWideSession(IDocumentStore store)
        {
            return store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
        }

        // The database nodes. The first one refuses in the tests of splits
        protected static List<RavenServer> DatabaseNodes(List<RavenServer> nodes, RavenServer leader) => nodes.Where(n => n != leader).ToList();

        protected static async Task StoreAsync(IDocumentStore store, params string[] ids)
        {
            using var session = OpenClusterWideSession(store);
            foreach (var id in ids)
                await session.StoreAsync(new User { Name = id }, id);
            await session.SaveChangesAsync();
        }

        protected static async Task StoreExpiringAsync(IDocumentStore store, string expires, params string[] ids)
        {
            using var session = OpenClusterWideSession(store);
            foreach (var id in ids)
            {
                var user = new User { Name = id };
                await session.StoreAsync(user, id);
                session.Advanced.GetMetadataFor(user)[Constants.Documents.Metadata.Expires] = expires;
            }
            await session.SaveChangesAsync();
        }

        protected static async Task UpdateAsync(IDocumentStore store, params string[] ids)
        {
            using var session = OpenClusterWideSession(store);
            var users = await session.LoadAsync<User>(ids);
            foreach (var user in users.Values)
                user.Name = Guid.NewGuid().ToString();
            await session.SaveChangesAsync();
        }

        // One node holds another guard, so it refuses the transaction that the other nodes accept. Its count stays behind
        protected static async Task UpdateOnAllExceptAsync(RavenServer refusing, RavenServer accepting, string database, string id)
        {
            Put(refusing, database, id, 5);
            using var pinned = Pinned(accepting, database);
            await UpdateAsync(pinned, id);
        }

        protected static async Task DeleteAsync(IDocumentStore store, params string[] ids)
        {
            using var session = OpenClusterWideSession(store);
            foreach (var id in ids)
                session.Delete(await session.LoadAsync<User>(id));
            await session.SaveChangesAsync();
        }

        // every node applied everything and wrote every transaction, and replication brought the documents to both database nodes
        protected static async Task SettleAsync(RavenServer leader, List<RavenServer> nodes, string database)
        {
            using var all = new AtomicGuardsNodes(leader.ServerStore, database, CancellationToken.None);
            await all.ReadKeysAsync(new AtomicGuardKeys());

            var databaseNodes = DatabaseNodes(nodes, leader);
            using var first = Pinned(databaseNodes[0], database);
            using var second = Pinned(databaseNodes[1], database);
            await AssertReplicatesAsync(first, second);
            await AssertReplicatesAsync(second, first);
        }

        private static async Task AssertReplicatesAsync(IDocumentStore from, IDocumentStore to)
        {
            var id = $"marker/{Guid.NewGuid()}";
            using (var session = from.OpenAsyncSession())
            {
                await session.StoreAsync(new User(), id);
                await session.SaveChangesAsync();
            }

            Assert.True(await WaitForValueAsync(async () =>
            {
                using var session = to.OpenAsyncSession();
                return await session.Advanced.ExistsAsync(id);
            }, true));
        }

        // the storage orders the keys by their bytes
        protected static readonly IComparer<string> StorageOrder = Comparer<string>.Create((a, b) =>
        {
            var bytesOfA = Encoding.UTF8.GetBytes(a);
            var bytesOfB = Encoding.UTF8.GetBytes(b);
            return bytesOfA.AsSpan().SequenceCompareTo(bytesOfB);
        });

        // writes into one node's own cluster storage, outside Raft
        protected static void Put(RavenServer node, string database, string id, long index, string expires = null)
        {
            OnNode(node, (context, items) => PutGuard(context, items, database, id, index, expires));
        }

        protected static void Delete(RavenServer node, string database, string id)
        {
            OnNode(node, (context, items) => RemoveGuard(context, items, database, id));
        }

        protected static void PutGuard(ClusterOperationContext context, Table items, string database, string id, long index, string expires = null)
        {
            var value = new AtomicGuard { Id = id, Expires = expires }.ToCompareExchangeValue(context);
            var add = new AddOrUpdateCompareExchangeCommand(database, Prefix + id, value, index: 0, context, "test", fromBackup: true);
            add.Execute(context, items, index);
        }

        protected static void RemoveGuard(ClusterOperationContext context, Table items, string database, string id)
        {
            var remove = new RemoveCompareExchangeCommand(database, Prefix + id, index: 0, context, "test", fromBackup: true);
            remove.Execute(context, items, index: 1);
        }

        protected static void OnNode(RavenServer node, Action<ClusterOperationContext, Table> action)
        {
            using (node.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                var items = tx.InnerTransaction.OpenTable(ClusterStateMachine.CompareExchangeSchema, ClusterStateMachine.CompareExchange);
                action(context, items);
                tx.Commit();
            }
        }

        protected static Dictionary<string, (long Index, string Expires)> Read(RavenServer node, string database)
        {
            var reader = new AtomicGuardsReader(node.ServerStore, database);
            return reader.ReadPage(after: null, take: int.MaxValue).Guards.ToDictionary(guard => guard.Key, guard => (guard.Index, guard.Expires));
        }

        protected static long IndexOf(RavenServer node, string database, string id)
        {
            return Read(node, database).TryGetValue(id.ToLowerInvariant(), out var guard) ? guard.Index : 0;
        }

        protected static long CountTombstones(RavenServer node, string database)
        {
            using (node.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
                return node.ServerStore.Cluster.GetNumberOfCompareExchangeTombstones(context, database);
        }

        protected static long Count(RavenServer node, string database)
        {
            using (node.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            {
                var counts = context.Transaction.InnerTransaction.ReadTree(ClusterStateMachine.TransactionCommandsCountPerDatabase);
                return ClusterTransactionCommand.GetPrevCount(context, counts, database);
            }
        }

        // Only for tests that write nothing before the counts are raised again: the next transaction would be stored under the number of an old one,
        // and the node would stop on it
        protected static unsafe void LowerCount(RavenServer node, string database, long by)
        {
            var count = Count(node, database) - by;
            OnNode(node, (context, _) =>
            {
                var counts = context.Transaction.InnerTransaction.ReadTree(ClusterStateMachine.TransactionCommandsCountPerDatabase);
                using (ClusterTransactionCommand.GetPrefix(context, database, out var key))
                using (counts.DirectAdd(key, sizeof(long), out var ptr))
                    *(long*)ptr = count;
            });
        }

        // what one node holds as documents, past its database change vector
        protected static async Task OnDocumentsAsync(RavenServer node, string database, Action<DocumentDatabase, DocumentsOperationContext> action)
        {
            var db = await node.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(database);
            using (db.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                action(db, context);
                tx.Commit();
            }
        }

        protected static async Task<string> NameOnNodeAsync(RavenServer node, string database, string id)
        {
            using var pinned = Pinned(node, database);
            using var session = pinned.OpenAsyncSession(new SessionOptions { NoTracking = true });
            return (await session.LoadAsync<User>(id))?.Name;
        }
    }
}
