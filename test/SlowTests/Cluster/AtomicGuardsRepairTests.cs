using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents;
using Raven.Server.ServerWide.AtomicGuards;
using Raven.Server.ServerWide.Commands;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Cluster
{
    public class AtomicGuardsRepairTests : AtomicGuardsTestBase
    {
        public AtomicGuardsRepairTests(ITestOutputHelper output) : base(output)
        {
        }

        // every way a guard can differ, on each node, and what must stay as it is
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Repair_MakesDifferentGuardsEqual_AndLeavesEqualOnesAlone()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var (a, b, l) = (DatabaseNodes(nodes, leader)[0], DatabaseNodes(nodes, leader)[1], leader);
                var future = DateTime.UtcNow.AddDays(1).ToString("o");
                await StoreAsync(store, "ok", "aBehind", "bBehind", "lBehind", "aMissing", "bMissing", "lMissing", "aAhead", "allDifferent", "allMissing", "Stuck/Equal");
                await StoreExpiringAsync(store, future, "exp/ok", "exp/one", "exp/missing");
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "x" }, "ordinary/equal");
                    await session.StoreAsync(new User { Name = "x" }, "ordinary/different");
                    await session.SaveChangesAsync();
                }
                await SettleAsync(leader, nodes, db);
                var expected = Read(l, db);

                Put(a, db, "aBehind", 5);
                Put(b, db, "bBehind", 6);
                Put(l, db, "lBehind", 7);
                Put(a, db, "aAhead", expected["aahead"].Index + 1); // the highest guard is not the right one if there is a document
                Delete(a, db, "aMissing");
                Delete(b, db, "bMissing");
                Delete(l, db, "lMissing");
                Put(a, db, "exp/one", expected["exp/one"].Index); // the right index without @expires
                Delete(b, db, "exp/missing");
                Put(a, db, "orphan/different", 5);
                Put(b, db, "orphan/different", 7);
                Put(l, db, "orphan/different", 6);
                Put(b, db, "orphan/one", 12);
                Put(a, db, "ordinary/different", 8);
                foreach (var node in nodes)
                {
                    Put(node, db, "allDifferent", 10 + nodes.IndexOf(node));

                    // equal on all nodes: wrong for their documents, or without a document, but they split no transaction
                    Delete(node, db, "allMissing");
                    Put(node, db, "Stuck/Equal", 4);
                    Put(node, db, "orphan/equal", 9);
                    Put(node, db, "ordinary/equal", 11);
                }

                expected.Remove("allmissing");
                expected["stuck/equal"] = (4, null);
                expected["orphan/equal"] = (9, null);
                expected["ordinary/equal"] = (11, null);
                expected["orphan/different"] = (7, null);
                expected["orphan/one"] = (12, null);
                expected["ordinary/different"] = (8, null);

                var notAGuard = new AtomicGuard { Id = "x" }.ToCompareExchangeValue(Sparrow.Json.JsonOperationContext.ShortTermSingleUse());
                await SendAsync(leader, nodes, new AddOrUpdateCompareExchangeCommand(db, "not-a-guard", notAGuard, index: 0, Sparrow.Json.JsonOperationContext.ShortTermSingleUse(), RaftIdGenerator.NewId()));

                var result = await RunRoundAsync(leader, db);
                Output.WriteLine(result.Message);
                Assert.Equal(13, result.Repaired);
                foreach (var node in nodes)
                    Assert.Equal(expected.OrderBy(x => x.Key), Read(node, db).OrderBy(x => x.Key));

                Assert.Equal(0, (await RunRoundAsync(leader, db)).Repaired);
                await UpdateAsync(store, "ok", "aBehind", "bBehind", "lBehind", "aMissing", "bMissing", "lMissing", "aAhead", "allDifferent", "exp/ok", "exp/one", "exp/missing");
                await SettleAsync(leader, nodes, db);
                AssertGuardsAreEqual(nodes, db);
                AssertCountsAreEqual(nodes, db);
            }
        }

        // the command decided from an old read: it must not touch what a later transaction wrote or deleted, on any node
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Command_LeavesAloneWhatChangedAfterItsRead()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, "updated", "deleted", "same");
                await SettleAsync(leader, nodes, db);
                var old = Read(leader, db);
                var readIndex = leader.ServerStore.LastRaftCommitIndex;

                await UpdateAsync(store, "updated");
                await DeleteAsync(store, "deleted");
                await StoreAsync(store, "created");
                await SettleAsync(leader, nodes, db);
                var expected = Read(leader, db);
                expected["same"] = (3, null);

                var guards = new List<AtomicGuard>
                {
                    new() { Key = "updated", Id = "updated", Index = old["updated"].Index },
                    new() { Key = "deleted", Id = "deleted", Index = old["deleted"].Index },
                    new() { Key = "created", Id = "created", Index = 3 },
                    new() { Key = "same", Id = "same", Index = 3 }
                };
                for (var i = 0; i < 2; i++) // a second copy of the command changes nothing
                {
                    await SendAsync(leader, nodes, new SetAtomicGuardsCommand(db, readIndex, guards, RaftIdGenerator.NewId()));
                    Assert.All(nodes, n => Assert.Equal(expected, Read(n, db)));
                }
            }
        }

        // A transaction that changes a guard between the read and the command. The change stays, and the next round finds the split
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Round_FindsWhatATransactionBrokeAgain()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var refusing = DatabaseNodes(nodes, leader)[0];
                using var accepting = Pinned(DatabaseNodes(nodes, leader)[1], db);
                await StoreAsync(store, "x", "healthy");
                await SettleAsync(leader, nodes, db);
                Put(refusing, db, "x", 5);

                // the command of the repair is about to enter the Raft log, the transaction is already there
                var before = leader.ServerStore.LastRaftCommitIndex;
                var once = 0;
                Task update = null;
                leader.ServerStore.Engine.BeforeAppendToRaftLog = (_, merged) =>
                {
                    if (merged.Command is SetAtomicGuardsCommand && System.Threading.Interlocked.Exchange(ref once, 1) == 0)
                        update = Task.Run(() => UpdateAsync(accepting, "x", "healthy"));
                };

                await UpdateAsync(accepting, "x", "healthy"); // the refusing node keeps its guards, so the healthy one differs too
                var first = await RunRoundAsync(leader, db);
                leader.ServerStore.Engine.BeforeAppendToRaftLog = null;
                await update;
                await SettleAsync(leader, nodes, db);

                var second = await RunRoundAsync(leader, db, first.NextFrom);
                Output.WriteLine($"{first.Message}; {second.Message}");
                AssertGuardsAreEqual(nodes, db);
                Assert.Equal(0, (await RunRoundAsync(leader, db)).Repaired);
                Assert.True(first.NextFrom >= before);
            }
        }

        // Two documents that the application always writes in one transaction, far apart in the order of the keys. While one guard differs, every transaction
        // breaks the other one again. A walk by key alone does not end this: a round by index repairs both in one command
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Rounds_EndWhenDocumentsFarApartAreAlwaysWrittenTogether()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, Enumerable.Range(0, 100).Select(i => $"m/{i:D3}").Append("a").Append("z").ToArray());
                await SettleAsync(leader, nodes, db);
                var refusing = DatabaseNodes(nodes, leader)[0];
                using var accepting = Pinned(DatabaseNodes(nodes, leader)[1], db);
                Put(refusing, db, "a", 5);
                Put(refusing, db, "z", 5);

                using var stop = new System.Threading.CancellationTokenSource();
                var written = 0;
                var writer = Task.Run(async () =>
                {
                    while (stop.IsCancellationRequested == false)
                    {
                        try
                        {
                            await UpdateAsync(accepting, "a", "z");
                            written++;
                        }
                        catch (Exception)
                        {
                            // refused while the guards differ
                        }

                        await Task.Delay(20);
                    }
                });

                long splitAfterWalk;
                AtomicGuardsResult round;
                var rounds = 0;
                try
                {
                    round = await RunRoundAsync(leader, db, pageSize: 1, onProgress: _ => Task.Delay(10).Wait());
                    splitAfterWalk = round.Repaired;
                    do
                    {
                        rounds++;
                        round = await RunRoundAsync(leader, db, round.NextFrom);
                        await Task.Delay(200);
                    } while (round.Repaired > 0 && rounds < 50);
                }
                finally
                {
                    await stop.CancelAsync();
                    await writer;
                }

                await SettleAsync(leader, nodes, db);
                Output.WriteLine($"{written} written, {splitAfterWalk} repaired by the walk, {rounds} rounds by index; {round.Message}");
                Assert.True(rounds < 50);
                AssertGuardsAreEqual(nodes, db);
            }
        }

        // One transaction with many documents, accepted by one node only. Its guards have one Raft index, a page must not cut them
        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [InlineData(1)]
        [InlineData(3)]
        public async Task RoundByIndex_SeesWholeTransactions(int indexesInPage)
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var ids = Enumerable.Range(0, 300).Select(i => $"ids/{i:D3}").ToArray();
                await StoreAsync(store, ids);
                await SettleAsync(leader, nodes, db);
                var first = await RunRoundAsync(leader, db);
                var refusing = DatabaseNodes(nodes, leader)[0];
                using var accepting = Pinned(DatabaseNodes(nodes, leader)[1], db);

                Put(refusing, db, "ids/000", 5);
                await UpdateAsync(accepting, ids);
                await DeleteAsync(accepting, "ids/001"); // refused too: the node holds an older guard
                await SettleAsync(leader, nodes, db);
                var differ = ids.Count(id => IndexOf(refusing, db, id) != IndexOf(leader, db, id));
                Assert.Equal(300, differ);

                var second = await RunRoundAsync(leader, db, first.NextFrom, pageSize: 7, indexesInPage);
                Assert.Equal(300, second.Repaired);
                AssertGuardsAreEqual(nodes, db);
            }
        }

        // ids that a wrong escaping, a wrong order or a wrong case would lose between the pages
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Repair_WalksEveryIdInPagesOfAnySize()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var ids = new[]
                {
                    "A", "a/1", "users/a b", "users/a", "users/a/0",
                    "Users/Ünï", "users/日本", "users/😀", "users/\uFF5E", "users/\uE000", "éa", "\u00E9b",
                    "u&s?e=r#s/%20+1", "z\"quote",
                    "Ωmega/" + new string('x', 400)
                };
                await StoreAsync(store, ids);
                await SettleAsync(leader, nodes, db);
                foreach (var node in nodes)
                    Put(node, db, "users/a\0b", 9);
                var expected = Read(leader, db);
                Assert.Equal(ids.Length + 1, expected.Count);

                foreach (var size in new[] { 1, 2, 3, 7, ids.Length + 1, 100 })
                {
                    Put(nodes[size % 3], db, "users/a\0b", 5);
                    for (var i = 0; i < ids.Length; i++)
                    {
                        if (i % 2 == 0)
                            Put(nodes[i % 3], db, ids[i], 5);
                        else
                            Delete(nodes[i % 3], db, ids[i]);
                    }

                    var result = await RunRoundAsync(leader, db, pageSize: size);
                    Assert.Equal((ids.Length + 1, ids.Length + 1), (result.Compared, result.Repaired));
                    Assert.All(nodes, node => Assert.Equal(expected, Read(node, db)));
                }
                await UpdateAsync(store, ids);
            }
        }

        // which of the 40 ids each of the 5 lists holds: the guards of 3 nodes, then the documents of 2
        private static IEnumerable<(string Name, Func<int, bool>[] Has)> Shapes()
        {
            Func<int, bool> all = _ => true;
            Func<int, bool> none = _ => false;
            Func<int, bool> first(int n) => i => i < n;
            Func<int, bool> without(int from, int count) => i => i < from || i >= from + count;

            yield return Shape("equal lists", all, all, all, all, all);
            yield return Shape("nothing at all", none, none, none, none, none);
            foreach (var length in new[] { 0, 3, 4, 8, 17 }) // the page is 4 keys, among others
            {
                yield return Shape($"one node has {length} guards", all, first(length), all, all, all);
                yield return Shape($"{length} guards on every node", first(length), first(length), first(length), all, all);
                yield return Shape($"{length} documents", all, all, all, first(length), first(length));
            }

            foreach (var from in new[] { 0, 15, Ids - 14 })
            {
                foreach (var length in new[] { 6, 14 })
                {
                    var gap = without(from, length);
                    yield return Shape($"gap of {length} from {from}: guards of one node", gap, all, all, all, all);
                    yield return Shape($"gap of {length} from {from}: guards of two nodes", gap, all, gap, all, all);
                    yield return Shape($"gap of {length} from {from}: documents of one node", all, all, all, gap, all);
                }
            }

            yield return Shape("every combination of the lists", InList(0), InList(1), InList(2), InList(3), InList(4));
            yield return Shape("shifted by one", i => i > 0, i => i > 1, i => i > 2, i => i > 3, all);
            yield return Shape("guards and documents take turns", i => i % 2 == 0, i => i % 2 == 0, i => i % 2 == 0, i => i % 2 == 1, i => i % 2 == 1);
            yield return Shape("all five lists take turns", i => i % 5 == 0, i => i % 5 == 1, i => i % 5 == 2, i => i % 5 == 3, i => i % 5 == 4);
            yield return Shape("one inside the other", all, without(0, 5), without(0, 10), i => i is > 14 and < 30, i => i is > 18 and < 25);
            yield return Shape("five lists without any overlap", i => i / 8 == 0, i => i / 8 == 1, i => i / 8 == 2, i => i / 8 == 3, i => i / 8 == 4);
            yield return Shape("the last key of a page is in one list only", i => i % 4 == 3, i => i % 4 != 3, i => i % 4 != 3, i => i % 4 != 3, i => i % 4 != 3);

            static Func<int, bool> InList(int list) => i => (i & (1 << list)) != 0;
            static (string, Func<int, bool>[]) Shape(string name, params Func<int, bool>[] has) => (name, has);
        }

        private const int Ids = 40;

        // every id once, whatever the pages of the nodes have in common
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Repair_WalksListsOfAnyShape()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var databaseNodes = DatabaseNodes(nodes, leader);
                foreach (var node in databaseNodes)
                    await BreakReplication(node.ServerStore, db); // so every database node can have other documents

                foreach (var (name, has) in Shapes())
                {
                    foreach (var size in new[] { 1, 4, 5, 1000 })
                    {
                        var guards = Enumerable.Range(0, 3).Select(node => CreateList(has[node], i => (i + node) % 3 == 0 ? 4 : 5)).ToList();
                        var documents = Enumerable.Range(3, 2).Select(list => CreateList(has[list], _ => 5)).ToList();
                        await SetAsync(nodes, databaseNodes, db, guards, documents);

                        var result = await RunRoundAsync(nodes[size % 3], db, pageSize: size);
                        Assert.True(result.Compared == guards.SelectMany(g => g.Keys).Distinct().Count(), $"{name}, page of {size}: {result.Message}");
                        var expected = Expected(guards, documents);
                        foreach (var node in nodes)
                            Assert.Equal(expected, Read(node, db).OrderBy(g => g.Key).Select(g => (g.Key, g.Value.Index)));
                    }
                }
            }

            static Dictionary<string, long> CreateList(Func<int, bool> has, Func<int, long> index)
            {
                return Enumerable.Range(0, Ids).Where(has).ToDictionary(i => $"ids/{i:D2}", index);
            }

            // the rule, written a second time: equal stays, else the document, else the highest guard
            static List<(string, long)> Expected(List<Dictionary<string, long>> guards, List<Dictionary<string, long>> documents)
            {
                var expected = new List<(string, long)>();
                foreach (var id in guards.SelectMany(g => g.Keys).Distinct().OrderBy(id => id))
                {
                    var indexes = guards.Select(g => g.GetValueOrDefault(id)).ToList();
                    var document = documents.Max(d => d.GetValueOrDefault(id));
                    if (indexes.Distinct().Count() == 1 || document == 0)
                        expected.Add((id, indexes.Max()));
                    else
                        expected.Add((id, document));
                }

                return expected;
            }
        }

        // makes the storage of every node hold exactly these guards and documents, 'id -> Raft index'
        private static async Task SetAsync(List<RavenServer> nodes, List<RavenServer> databaseNodes, string db, List<Dictionary<string, long>> guards, List<Dictionary<string, long>> documents)
        {
            for (var n = 0; n < nodes.Count; n++)
            {
                var wanted = guards[n];
                var now = Read(nodes[n], db);
                OnNode(nodes[n], (context, items) =>
                {
                    foreach (var id in now.Keys)
                        RemoveGuard(context, items, db, id);
                    foreach (var (id, index) in wanted)
                        PutGuard(context, items, db, id, index);
                });
            }

            for (var n = 0; n < databaseNodes.Count; n++)
            {
                var wanted = documents[n];
                await OnDocumentsAsync(databaseNodes[n], db, (database, context) =>
                {
                    for (var i = 0; i < Ids; i++)
                        database.DocumentsStorage.Delete(context, $"ids/{i:D2}", null);
                    foreach (var (id, index) in wanted)
                    {
                        var data = context.ReadObject(new DynamicJsonValue { ["@metadata"] = new DynamicJsonValue { ["@collection"] = "Users" } }, id);
                        database.DocumentsStorage.Put(context, id, null, data, changeVector: context.GetChangeVector($"RAFT:1-{database.DatabaseGroupId}, TRXN:{index}-{database.ClusterTransactionId}"));
                    }
                });
            }
        }

        // the repair says why it does not go on, and goes on from the same key when the reason is gone
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Repair_GoesOnWhenWhatStoppedItIsGone()
        {
            var (nodes, leader) = await CreateRaftCluster(3, watcherCluster: true, shouldRunInMemory: false);
            var databaseNodes = DatabaseNodes(nodes, leader);
            using var store = CreateStore(leader, databaseNodes.ToArray());
            var db = store.Database;
            var ids = Enumerable.Range(0, 10).Select(i => $"ids/{i}").ToArray();
            await StoreAsync(store, ids);
            await SettleAsync(leader, nodes, db);
            var expected = Read(leader, db);

            await StopAsync("ids/5",
                stop: () => OnDocumentsAsync(databaseNodes[0], db, (database, context) =>
                {
                    var document = context.ReadObject(new DynamicJsonValue { ["Name"] = "x" }, "ids/5");
                    database.DocumentsStorage.ConflictsStorage.AddConflict(context, "ids/5", DateTime.UtcNow.Ticks, document, "A:1-0123456789012345678901", "Users", DocumentFlags.None);
                }),
                goOn: () => OnDocumentsAsync(databaseNodes[0], db, (database, context) => database.DocumentsStorage.Delete(context, "ids/5", null)));

            var stopped = nodes.IndexOf(databaseNodes[1]);
            (string DataDirectory, string Url, string NodeTag) old = default;
            await StopAsync($"Node {databaseNodes[1].ServerStore.NodeTag} did not answer",
                stop: async () => old = await DisposeServerAndWaitForFinishOfDisposalAsync(nodes[stopped]),
                goOn: () =>
                {
                    nodes[stopped] = GetNewServer(new ServerCreationOptions
                    {
                        DeletePrevious = false,
                        RunInMemory = false,
                        DataDirectory = old.DataDirectory,
                        CustomSettings = new Dictionary<string, string> { [RavenConfiguration.GetKey(x => x.Core.ServerUrls)] = old.Url }
                    });
                    return Task.CompletedTask;
                });

            async Task StopAsync(string reason, Func<Task> stop, Func<Task> goOn)
            {
                foreach (var id in ids)
                    Put(leader, db, id, 4);

                string error = null;
                var stopped = false;
                var upTo = new List<string>();
                await RunRoundAsync(leader, db, pageSize: 3, onProgress: progress =>
                {
                    upTo.Add(progress.ComparedUpTo);
                    if (stopped == false)
                    {
                        stopped = true;
                        stop().GetAwaiter().GetResult();
                    }
                    else if (progress.LastError != null && error == null)
                    {
                        error = progress.LastError;
                        goOn().GetAwaiter().GetResult();
                    }
                });

                Output.WriteLine(error);
                Assert.Contains(reason, error);
                Assert.Equal(new[] { "ids/2", "ids/5", "ids/8", null }, upTo.Distinct());
                Assert.All(nodes, n => Assert.Equal(expected.Where(g => g.Key != "ids/5"), Read(n, db).Where(g => g.Key != "ids/5")));
                AssertGuardsAreEqual(nodes, db);
            }
        }

        // the way of the operator: the endpoints and the results of the operations
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Requests_RunAsServerOperations()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, "x", "y");
                await SettleAsync(leader, nodes, db);
                await UpdateOnAllExceptAsync(DatabaseNodes(nodes, leader)[0], DatabaseNodes(nodes, leader)[1], db, "x");
                await SettleAsync(leader, nodes, db);
                var expected = Read(leader, db);

                var first = await RunOperationAsync(nodes[1], $"repair?database={db}"); // on any node
                Assert.Equal((2, 1), (first.GetProperty("Compared").GetInt64(), first.GetProperty("Repaired").GetInt64()));
                Assert.All(nodes, n => Assert.Equal(expected, Read(n, db)));

                var nothing = await RunOperationAsync(leader, $"repair?database={db}&from={leader.ServerStore.LastRaftCommitIndex}");
                Assert.StartsWith("Compared 0 guards", nothing.GetProperty("Message").GetString());

                await UpdateAsync(store, "y");
                var second = await RunOperationAsync(leader, $"repair?database={db}&from={first.GetProperty("NextFrom")}");
                Assert.Equal((1, 0), (second.GetProperty("Compared").GetInt64(), second.GetProperty("Repaired").GetInt64()));

                await SettleAsync(leader, nodes, db);
                var align = await RunOperationAsync(leader, $"align-counts?database={db}");
                Assert.StartsWith("The counts are equal", align.GetProperty("Message").GetString());
                AssertCountsAreEqual(nodes, db);
            }
        }

        // a typo must not look like a repair that found nothing
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Requests_RefuseADatabaseThatDoesNotExist()
        {
            var server = GetNewServer();
            using var client = new HttpClient();
            foreach (var request in new[] { "repair", "align-counts" })
            {
                var response = await client.PostAsync($"{server.WebUrl}/admin/atomic-guards/{request}?database=typo", null);
                var answer = await response.Content.ReadAsStringAsync();
                Assert.False(response.IsSuccessStatusCode, $"{request}: {answer}");
                Assert.Contains("Database 'typo' does not exist", answer);
            }
        }

        // the nodes ask each other with the server's own certificate. If that disposes it, the node answers no request any more
        [RavenFact(RavenTestCategory.ClusterTransactions | RavenTestCategory.Certificates)]
        public async Task Repair_OnASecuredClusterLeavesTheServerCertificateUsable()
        {
            var (nodes, leader, certificates) = await CreateRaftClusterWithSsl(3, watcherCluster: true);
            var admin = Certificates.RegisterClientCertificate(certificates, new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin, leader);
            using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2, AdminCertificate = admin, ClientCertificate = admin });
            await StoreAsync(store, "x");
            var index = IndexOf(leader, store.Database, "x");
            for (var i = 0; i < 2; i++)
            {
                Put(leader, store.Database, "x", 5);
                Assert.Equal(1, (await RunRoundAsync(leader, store.Database)).Repaired);
                Assert.Equal(index, IndexOf(leader, store.Database, "x"));
            }

            Assert.NotEqual(IntPtr.Zero, leader.Certificate.ClientCertificate.Handle);
            await UpdateAsync(store, "x");
        }
    }
}
