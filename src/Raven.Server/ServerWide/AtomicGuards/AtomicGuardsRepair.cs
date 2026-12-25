using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations;
using Raven.Client.Util;
using Raven.Server.ServerWide.Commands;
using Sparrow.Logging;

namespace Raven.Server.ServerWide.AtomicGuards
{
    // Finds the guards that are not the same on all nodes and makes them the same, while the application goes on.
    // It works in rounds. The first one compares every guard, the next ones only what changed since the round before.
    public sealed class AtomicGuardsRepair
    {
        private const int GuardsInCommand = 1024;

        private readonly ServerStore _server;
        private readonly string _database;
        private readonly AtomicGuardsNodes _nodes;
        private readonly Action<IOperationProgress> _onProgress;
        private readonly CancellationToken _token;
        private readonly Logger _log;

        internal int PageSize = 4096;
        internal int IndexesInPage = 1024;

        public readonly AtomicGuardsResult Result = new();

        public AtomicGuardsRepair(ServerStore server, string database, AtomicGuardsNodes nodes, Action<IOperationProgress> onProgress, CancellationToken token)
        {
            _server = server;
            _database = database;
            _nodes = nodes;
            _onProgress = onProgress;
            _token = token;
            _log = LoggingSource.Instance.GetLogger<AtomicGuardsRepair>(database);

            // Every node answers with at least this index. So this round sees every change up to here, and the next one starts from here
            Result.NextFrom = nodes.MinIndex;
        }

        public async Task CompareAllAsync()
        {
            string after = null;
            do
            {
                after = await RetryAsync(() => ComparePageAsync(after));
                Report(after);
            } while (after != null);
        }

        public async Task CompareChangedAsync(long from)
        {
            do
            {
                // The pages are ranges of Raft indexes, so a page never ends in the middle of a transaction
                var to = Math.Min(from + IndexesInPage, Result.NextFrom);
                from = await RetryAsync(() => CompareChangedPageAsync(from, to));
                Report(from.ToString());
            } while (from < Result.NextFrom);
        }

        // Returns the key to go on from, null at the end
        private async Task<string> ComparePageAsync(string after)
        {
            // Almost all pages are the same on all nodes, and a hash shows it many times faster than the guards themselves
            var pages = await _nodes.ReadPageHashAsync(after, PageSize);
            var first = pages.Values.First();
            if (pages.Values.Any(page => page.Hash != first.Hash))
                return await CompareGuardsOfPageAsync(after);

            Result.Compared += first.Count;
            return first.LastKey;
        }

        private async Task<string> CompareGuardsOfPageAsync(string after)
        {
            var answers = await _nodes.ReadPageAsync(after, PageSize);
            var pages = answers.Values.Select(answer => answer.Guards).ToList();
            var last = GetLastCommonKey(pages);

            var keys = new HashSet<string>();
            foreach (var guard in pages.SelectMany(page => page))
            {
                if (last == null || CompareInStorageOrder(guard.Key, last) <= 0)
                    keys.Add(guard.Key);
            }

            var copies = CollectCopies(keys, answers);
            var different = keys.Where(key => copies[key].AreGuardsEqual() == false);
            await RepairAsync(different);
            Result.Compared += keys.Count;
            return last;
        }

        private async Task<long> CompareChangedPageAsync(long from, long to)
        {
            var answers = await _nodes.ReadChangedKeysAsync(from, to);
            var changed = answers.Values.SelectMany(answer => answer.Keys).ToHashSet();
            await RepairAsync(changed);
            Result.Compared += changed.Count;
            return to;
        }

        private async Task RepairAsync(IEnumerable<string> keys)
        {
            foreach (var chunk in keys.Chunk(GuardsInCommand))
            {
                var together = chunk.ToList();
                var answers = await _nodes.ReadKeysAsync(new AtomicGuardKeys { Keys = together });
                var right = ChooseRightGuards(together, answers);
                if (right.Count == 0)
                    continue;

                // If a transaction changes a guard after this index, the command leaves it alone, and the next round finds it
                var readIndex = answers.Values.Min(answer => answer.Index);
                await SendAsync(new SetAtomicGuardsCommand(_database, readIndex, right, RaftIdGenerator.NewId()));
                Result.Repaired += right.Count;
            }
        }

        private List<AtomicGuard> ChooseRightGuards(List<string> keys, Dictionary<string, AtomicGuardsAnswer> answers)
        {
            var right = new List<AtomicGuard>();
            foreach (var copies in CollectCopies(keys, answers).Values)
            {
                if (copies.AreGuardsEqual())
                    continue;

                var guard = copies.ChooseRight();
                right.Add(guard);
                if (_log.IsOperationsEnabled)
                    _log.Operations($"The guard of '{guard.Id}' differs: {copies}. Setting it to {guard.Index} on all nodes ({string.Join("/", answers.Keys)})");
            }

            return right;
        }

        private async Task SendAsync(CommandBase command)
        {
            var (index, _) = await _server.SendToLeaderAsync(command, _token);
            _nodes.MinIndex = index;
        }

        private static Dictionary<string, AtomicGuardCopies> CollectCopies(IEnumerable<string> keys, Dictionary<string, AtomicGuardsAnswer> answers)
        {
            var guards = answers.Values.Select(answer => answer.Guards.ToDictionary(guard => guard.Key)).ToList();
            var documents = answers.Values.Select(answer => answer.Documents.ToDictionary(document => document.Key)).ToList();

            var copies = new Dictionary<string, AtomicGuardCopies>();
            foreach (var key in keys)
                copies.Add(key, new AtomicGuardCopies(FromEveryNode(guards, key), FromEveryNode(documents, key)));

            return copies;

            static List<AtomicGuard> FromEveryNode(List<Dictionary<string, AtomicGuard>> nodes, string key)
            {
                return nodes.Select(node => node.GetValueOrDefault(key)).ToList();
            }
        }

        // A full page can have more keys behind it, so the pages can be compared only up to the lowest end. Null if every node is at its end
        private string GetLastCommonKey(List<List<AtomicGuard>> pages)
        {
            string last = null;
            foreach (var page in pages)
            {
                if (page.Count < PageSize)
                    continue;

                var end = page[^1].Key;
                if (last == null || CompareInStorageOrder(end, last) < 0)
                    last = end;
            }

            return last;
        }

        // The storage compares bytes. An ordinal comparison of strings has another order for some characters
        private static int CompareInStorageOrder(string a, string b)
        {
            return Encoding.UTF8.GetBytes(a).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(b));
        }

        // Does the same page again until it works. The operator sees why it does not, and can cancel the operation
        private async Task<T> RetryAsync<T>(Func<Task<T>> comparePage)
        {
            while (true)
            {
                try
                {
                    var result = await comparePage();
                    Result.LastError = null;
                    return result;
                }
                catch (Exception e) when (_token.IsCancellationRequested == false)
                {
                    Result.LastError = e.Message;
                    _onProgress?.Invoke(Result);
                    await Task.Delay(TimeSpan.FromSeconds(1), _token);
                }
            }
        }

        private void Report(string comparedUpTo)
        {
            Result.ComparedUpTo = comparedUpTo;
            Result.Message = $"Compared {Result.Compared:#,#;;0} guards, repaired {Result.Repaired:#,#;;0}. The next round: from={Result.NextFrom}";
            _onProgress?.Invoke(Result);
        }
    }
}
