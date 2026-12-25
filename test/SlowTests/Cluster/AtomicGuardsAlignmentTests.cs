using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Rachis;
using Raven.Server.ServerWide.AtomicGuards;
using Raven.Server.ServerWide.Commands;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Cluster
{
    // The last step: what the rounds cannot see, and the counts
    public class AtomicGuardsAlignmentTests : AtomicGuardsTestBase
    {
        public AtomicGuardsAlignmentTests(ITestOutputHelper output) : base(output)
        {
        }

        // A delete that two nodes accepted and one refused. Its tombstone is cleaned before the next round, so no read by Raft index shows it
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Alignment_FindsASplitDeleteWhoseTombstoneWasCleaned()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var (refusing, accepting) = (DatabaseNodes(nodes, leader)[0], DatabaseNodes(nodes, leader)[1]);
                await StoreAsync(store, "x", "y");
                await SettleAsync(leader, nodes, db);
                Put(refusing, db, "y", 5);
                var first = await RunRoundAsync(leader, db);

                Put(refusing, db, "y", 5);
                using (var pinned = Pinned(accepting, db))
                    await DeleteAsync(pinned, "x", "y");
                await SettleAsync(leader, nodes, db);
                Assert.Equal((true, false, false), (Has(refusing), Has(accepting), Has(leader)));

                await SendAsync(leader, nodes, new CleanCompareExchangeTombstonesCommand(db, leader.ServerStore.LastRaftCommitIndex, 1024, RaftIdGenerator.NewId()));
                Assert.All(nodes, n => Assert.Equal(0, CountTombstones(n, db)));

                var second = await RunRoundAsync(leader, db, first.NextFrom);
                Assert.Equal(0, second.Repaired);
                Assert.Equal((true, false, false), (Has(refusing), Has(accepting), Has(leader))); // missed

                Assert.StartsWith("The counts are equal", await AlignAsync(leader, db));
                AssertGuardsAreEqual(nodes, db);
                await AssertWritesAreKeptAsync(nodes, leader, store, "x", "y");

                bool Has(RavenServer node) => Read(node, db).ContainsKey("x");
            }
        }

        // A change with an @expires that is already past, accepted by two nodes. The cleanup deletes the guard there without any trace. The third node keeps
        // the old guard without @expires for ever
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Alignment_FindsAnExpiredGuardThatLeftNoTrace()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var (refusing, accepting) = (DatabaseNodes(nodes, leader)[0], DatabaseNodes(nodes, leader)[1]);
                await StoreAsync(store, "x", "y");
                await SettleAsync(leader, nodes, db);
                var first = await RunRoundAsync(leader, db);

                Put(refusing, db, "y", 5);
                using (var pinned = Pinned(accepting, db))
                using (var session = OpenClusterWideSession(pinned))
                {
                    var x = await session.LoadAsync<User>("x");
                    session.Advanced.GetMetadataFor(x)["@expires"] = DateTime.UtcNow.AddMinutes(-1).ToString("o");
                    (await session.LoadAsync<User>("y")).Name = "changed";
                    await session.SaveChangesAsync();
                }

                await SendAsync(leader, nodes, new DeleteExpiredCompareExchangeCommand(DateTime.UtcNow.Ticks, 1024, RaftIdGenerator.NewId()));
                await SettleAsync(leader, nodes, db);
                Assert.Equal((true, false, false), (Has(refusing), Has(accepting), Has(leader)));

                var second = await RunRoundAsync(leader, db, first.NextFrom);
                Assert.Equal(1, second.Repaired); // y only
                Assert.Equal((true, false, false), (Has(refusing), Has(accepting), Has(leader))); // missed

                Assert.StartsWith("The counts are equal", await AlignAsync(leader, db));
                AssertGuardsAreEqual(nodes, db);
                await SendAsync(leader, nodes, new DeleteExpiredCompareExchangeCommand(DateTime.UtcNow.Ticks, 1024, RaftIdGenerator.NewId()));
                AssertGuardsAreEqual(nodes, db);
                await AssertWritesAreKeptAsync(nodes, leader, store, "y"); // x is expired and only waits for its deletion

                bool Has(RavenServer node) => Read(node, db).ContainsKey("x");
            }
        }

        // Why a longer interval of the tombstone cleanup does not replace the last comparison of all guards: a new leader cleans at once
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task TombstonesAreCleanedByANewLeader_WhateverTheIntervalIs()
        {
            var settings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Cluster.CompareExchangeTombstonesCleanupInterval)] = "100000",
                [RavenConfiguration.GetKey(x => x.Cluster.StabilizationTime)] = "1",
                [RavenConfiguration.GetKey(x => x.Cluster.MaxClusterTransactionCompareExchangeTombstoneCheckInterval)] = "0"
            };
            var (nodes, leader) = await CreateRaftCluster(3, customSettings: settings);
            using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });
            var db = store.Database;
            await StoreAsync(store, "x", "y");
            await Task.Delay(5_000); // the first pass of the first leader
            await DeleteAsync(store, "x");
            await StoreAsync(store, "later");
            await Task.Delay(5_000);
            Assert.All(nodes, n => Assert.Equal(1, CountTombstones(n, db)));

            leader.ServerStore.Engine.CurrentLeader.StepDown();
            Assert.True(await WaitForValueAsync(() => nodes.All(n => CountTombstones(n, db) == 0), true, timeout: 30_000));
        }

        // The node refused the last transaction, but has its document by replication. A client that read the document asks the node to wait for this transaction
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Alignment_LetsTheRefusingNodeAnswerAtOnce()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var refusing = DatabaseNodes(nodes, leader)[0];
                await StoreAsync(store, "x");
                await SettleAsync(leader, nodes, db);
                await UpdateOnAllExceptAsync(refusing, DatabaseNodes(nodes, leader)[1], db, "x");
                await SettleAsync(leader, nodes, db);

                Assert.StartsWith("The counts are equal", await AlignAsync(leader, db));
                using var pinned = Pinned(refusing, db);
                await UpdateAsync(pinned, "x"); // without a wake-up it waits for up to 5 minutes
            }
        }

        // a node with the highest count can leave the cluster, but its numbers stay in the documents of the others: the new count must be above them
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Counts_AreRaisedAboveEveryNumberInTheDocuments()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, Enumerable.Range(0, 30).Select(i => $"old/{i}").ToArray());
                await SettleAsync(leader, nodes, db);
                foreach (var node in nodes)
                    LowerCount(node, db, 30);

                var message = await AlignAsync(leader, db);
                Output.WriteLine(message);
                Assert.All(nodes, n => Assert.Equal(30, Count(n, db)));

                Assert.StartsWith("The counts are equal: 30", await AlignAsync(leader, db)); // sent twice
                Assert.All(nodes, n => Assert.Equal(30, Count(n, db)));
                await AssertWritesAreKeptAsync(nodes, leader, store, "old/1", "new/1", "new/2");
            }
        }

        // The node got the document by replication, with the highest number, before it wrote the transaction itself. The numbers in the documents are equal,
        // but the node still has something to write
        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Counts_StayWhileANodeHasNotWrittenEverything()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, "x");
                await SettleAsync(leader, nodes, db);
                var (behind, other) = (DatabaseNodes(nodes, leader)[0], DatabaseNodes(nodes, leader)[1]);
                var hold = new ManualResetEventSlim();
                behind.ServerStore.ForTestingPurposesOnly().BeforeExecuteClusterTransactionBatch = (_, _) => hold.Wait(TimeSpan.FromSeconds(30));
                using (var pinned = Pinned(other, db))
                    await StoreAsync(pinned, "late");
                Assert.Equal("late", await WaitForValueAsync(() => NameOnNodeAsync(behind, db, "late"), "late")); // by replication

                LowerCount(other, db, 1);
                var counts = nodes.Select(n => Count(n, db)).ToList();
                var message = await AlignAsync(leader, db);
                Output.WriteLine(message);
                Assert.Contains($"Node {behind.ServerStore.NodeTag} accepted the transaction", message);
                Assert.Equal(counts, nodes.Select(n => Count(n, db)));

                behind.ServerStore.ForTestingPurposesOnly().BeforeExecuteClusterTransactionBatch = null;
                hold.Set();
                await SettleAsync(leader, nodes, db);
                Assert.StartsWith("The counts are equal: 2", await AlignAsync(leader, db));
                await AssertWritesAreKeptAsync(nodes, leader, store, "x", "late", "new");
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Counts_StayWhileReplicationIsNotFinished()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, "x");
                await SettleAsync(leader, nodes, db);
                var (behind, other) = (DatabaseNodes(nodes, leader)[0], DatabaseNodes(nodes, leader)[1]);
                var replication = await BreakReplication(other.ServerStore, db);
                await UpdateOnAllExceptAsync(refusing: behind, accepting: other, db, "x");

                var message = await AlignAsync(leader, db);
                Output.WriteLine(message);
                Assert.Contains("RAFT in the documents: ", message);
                Assert.Contains($"{behind.ServerStore.NodeTag} 1", message);
                Assert.Contains($"{other.ServerStore.NodeTag} 2", message);
                Assert.Equal(1, Count(behind, db));

                replication.Mend();
                await SettleAsync(leader, nodes, db);
                Assert.StartsWith("The counts are equal: 2", await AlignAsync(leader, db));
                await AssertWritesAreKeptAsync(nodes, leader, store, "x", "new");
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Counts_StayWhenANodeIsDown()
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, "x");
                await SettleAsync(leader, nodes, db);
                LowerCount(leader, db, 1);
                var down = DatabaseNodes(nodes, leader)[0];
                await DisposeServerAndWaitForFinishOfDisposalAsync(down);

                var error = await Assert.ThrowsAsync<InvalidOperationException>(() => AlignAsync(leader, db));
                Assert.Contains($"Node {down.ServerStore.NodeTag} did not answer", error.Message);
                Assert.Equal(0, Count(leader, db));
            }
        }

        // the application was not stopped: a write during the comparison, or after it and before the counts are raised
        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Counts_AWriteInBetweenIsReported(bool duringTheComparison)
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                await StoreAsync(store, "x");
                await SettleAsync(leader, nodes, db);
                await UpdateOnAllExceptAsync(DatabaseNodes(nodes, leader)[0], DatabaseNodes(nodes, leader)[1], db, "x");
                await SettleAsync(leader, nodes, db);

                Task write = null;
                leader.ServerStore.Engine.BeforeAppendToRaftLog = (context, merged) =>
                {
                    if (duringTheComparison || merged.Command is not RaiseClusterTransactionCountCommand { Count: > 0 })
                        return;

                    // the transaction enters the log right before the command
                    var count = nodes.Select(n => Count(n, db)).Max();
                    foreach (var node in nodes.Where(n => n != leader))
                        LowerCount(node, db, -5);
                    Output.WriteLine($"the counts moved from {count}");
                };

                var message = await AlignAsync(leader, db, onProgress: _ =>
                {
                    if (duringTheComparison && write == null)
                    {
                        write = StoreAsync(store, "during");
                        write.GetAwaiter().GetResult();
                    }
                });
                leader.ServerStore.Engine.BeforeAppendToRaftLog = null;
                Output.WriteLine(message);
                Assert.Contains("the application was still writing", message, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("The counts are equal", message);

                await SettleAsync(leader, nodes, db);
                Assert.StartsWith("The counts are equal", await AlignAsync(leader, db));
                AssertCountsAreEqual(nodes, db);
                await AssertWritesAreKeptAsync(nodes, leader, store, "x", "new");
            }
        }

        // The whole order: damage, rounds while the application writes, stop, alignment, start. Every write that is acknowledged after the alignment is on both nodes
        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        public async Task WholeOrder_LosesNoWriteAfterTheAlignment(int seed)
        {
            var (nodes, leader, store) = await CreateAsync();
            using (store)
            {
                var db = store.Database;
                var ids = Enumerable.Range(0, 2_000).Select(i => $"users/{i:D4}").ToArray();
                await StoreAsync(store, ids);
                await SettleAsync(leader, nodes, db);

                var random = new Random(seed);
                for (var i = 0; i < ids.Length; i += 10) // every tenth guard differs on one node
                {
                    var node = nodes[random.Next(3)];
                    if (random.Next(2) == 0)
                        Put(node, db, ids[i], 5);
                    else
                        Delete(node, db, ids[i]);
                }

                var before = new Writers(store, ids, seed);
                await Task.Delay(1_000); // the damaged guards split transactions and break healthy guards
                var round = await RunRoundAsync(leader, db);
                Output.WriteLine(round.Message);
                for (var i = 0; i < 3; i++)
                {
                    round = await RunRoundAsync(leader, db, round.NextFrom);
                    Output.WriteLine(round.Message);
                }

                await before.StopAsync();
                Output.WriteLine($"before: acknowledged {before.Acknowledged.Count}, failed {before.Failed}; counts {string.Join("/", nodes.Select(n => Count(n, db)))}");
                await SettleAsync(leader, nodes, db);
                var message = await AlignAsync(leader, db);
                Output.WriteLine(message);
                Assert.StartsWith("The counts are equal", message);

                var after = new Writers(store, ids, seed + 1);
                await Task.Delay(3_000);
                await after.StopAsync();
                await SettleAsync(leader, nodes, db);
                Output.WriteLine($"after: acknowledged {after.Acknowledged.Count}, failed {after.Failed}: {after.LastError}");

                AssertGuardsAreEqual(nodes, db);
                AssertCountsAreEqual(nodes, db);
                Assert.NotEmpty(after.Acknowledged);
                foreach (var node in DatabaseNodes(nodes, leader))
                {
                    using var pinned = Pinned(node, db);
                    using var session = pinned.OpenAsyncSession(new SessionOptions { NoTracking = true });
                    var documents = await session.LoadAsync<User>(after.Acknowledged.Keys);
                    Assert.All(after.Acknowledged, written => Assert.Equal(written.Value, documents[written.Key].Name));
                }
            }
        }

        // One writer for each document, so its last acknowledged value is known
        private sealed class Writers
        {
            public readonly ConcurrentDictionary<string, string> Acknowledged = new();
            public int Failed;
            public string LastError;

            private readonly IDocumentStore _store;
            private readonly CancellationTokenSource _stop = new();
            private readonly Task[] _tasks;

            public Writers(IDocumentStore store, string[] ids, int seed)
            {
                _store = store;
                _tasks = Enumerable.Range(0, 6).Select(w => Task.Run(() => WriteAsync(ids.Where((_, i) => i % 6 == w).ToArray(), new Random(seed * 100 + w)))).ToArray();
            }

            public async Task StopAsync()
            {
                await _stop.CancelAsync();
                await Task.WhenAll(_tasks);
            }

            private async Task WriteAsync(string[] mine, Random random)
            {
                while (_stop.IsCancellationRequested == false)
                {
                    var value = Guid.NewGuid().ToString();
                    var picked = Enumerable.Range(0, random.Next(1, 4)).Select(_ => mine[random.Next(mine.Length)]).Distinct().ToArray();
                    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    try
                    {
                        using var session = OpenClusterWideSession(_store);
                        foreach (var id in picked)
                            (await session.LoadAsync<User>(id, timeout.Token)).Name = value;
                        await session.SaveChangesAsync(timeout.Token);
                        foreach (var id in picked)
                            Acknowledged[id] = value;
                    }
                    catch (Exception e)
                    {
                        foreach (var id in picked)
                            Acknowledged.TryRemove(id, out _); // unknown until the next acknowledged write
                        Interlocked.Increment(ref Failed);
                        LastError = e.Message.Split('\n')[0];
                    }

                    await Task.Delay(5);
                }
            }
        }

        // writes through both database nodes, and every node has the last value
        private static async Task AssertWritesAreKeptAsync(List<RavenServer> nodes, RavenServer leader, IDocumentStore store, params string[] ids)
        {
            var db = store.Database;
            var last = new Dictionary<string, string>();
            foreach (var node in DatabaseNodes(nodes, leader))
            {
                using var pinned = Pinned(node, db);
                foreach (var id in ids)
                {
                    var name = Guid.NewGuid().ToString();
                    using var session = OpenClusterWideSession(pinned);
                    var user = await session.LoadAsync<User>(id);
                    if (user == null)
                        await session.StoreAsync(new User { Name = name }, id);
                    else
                        user.Name = name;
                    await session.SaveChangesAsync();
                    last[id] = name;
                }
                await SettleAsync(leader, nodes, db);
            }

            AssertGuardsAreEqual(nodes, db);
            AssertCountsAreEqual(nodes, db);
            foreach (var node in DatabaseNodes(nodes, leader))
            {
                foreach (var id in ids)
                    Assert.Equal(last[id], await NameOnNodeAsync(node, db, id));
            }
        }
    }
}
