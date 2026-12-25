using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Util;
using Raven.Server.ServerWide.Commands;

namespace Raven.Server.ServerWide.AtomicGuards
{
    // The last step, after the application stopped writing to the database: proves that all guards are equal, then makes the counts equal.
    // While a guard differs, the next transactions would drive the counts apart again.
    public sealed class ClusterTransactionCountsAlignment
    {
        private readonly ServerStore _server;
        private readonly string _database;
        private readonly AtomicGuardsNodes _nodes;
        private readonly AtomicGuardsRepair _repair;
        private readonly CancellationToken _token;

        public ClusterTransactionCountsAlignment(ServerStore server, string database, AtomicGuardsNodes nodes, AtomicGuardsRepair repair, CancellationToken token)
        {
            _server = server;
            _database = database;
            _nodes = nodes;
            _repair = repair;
            _token = token;
        }

        public async Task RunAsync()
        {
            _repair.Result.Message = await AlignAsync();
        }

        // Returns what the operator has to know. If something is not ready, nothing changes and the operator sends the request again
        private async Task<string> AlignAsync()
        {
            var before = await RaiseAsync(0);
            var reason = FindWhatIsNotReady(before);
            if (reason != null)
                return $"The counts were not changed. {reason}";

            await _repair.CompareAllAsync();

            // A transaction that any node accepted raised the count of this node
            var after = await RaiseAsync(0);
            var anyTransaction = after.Any(node => node.Value.Count != before[node.Key].Count);
            if (anyTransaction)
                return $"The counts were not changed. The application was still writing while the guards were compared: {Describe(before)}, then {Describe(after)}";

            var highest = after.Values.Max(count => Math.Max(count.Count, count.HighestInDocuments ?? 0));
            var aligned = await RaiseAsync(highest);
            if (aligned.Values.Any(count => count.Count != highest))
                return $"The counts are NOT equal, the application was still writing. They were raised to {highest}, then the nodes had {Describe(aligned)}";

            return $"The counts are equal: {highest} on every node, before: {Describe(before)}. " +
                   $"Compared {_repair.Result.Compared:#,#;;0} guards, repaired {_repair.Result.Repaired:#,#;;0}. The application can start";
        }

        // Every node answers after it applied the command, so also after every transaction that was in the Raft log before it
        private async Task<Dictionary<string, ClusterTransactionCount>> RaiseAsync(long count)
        {
            var command = new RaiseClusterTransactionCountCommand(_database, count, RaftIdGenerator.NewId());
            var (index, _) = await _server.SendToLeaderAsync(command, _token);
            _nodes.MinIndex = index;
            return await _nodes.ReadCountsAsync();
        }

        private static string FindWhatIsNotReady(Dictionary<string, ClusterTransactionCount> counts)
        {
            foreach (var (tag, count) in counts)
            {
                // Equal numbers in the documents do not show this: a number can come by replication from the other node
                if (count.HighestInDocuments != null && count.LastWritten < count.LastAccepted)
                    return $"Node {tag} accepted the transaction {count.LastAccepted}, but wrote its documents only up to {count.LastWritten}";
            }

            var numbers = counts.Where(node => node.Value.HighestInDocuments != null).ToList();
            if (numbers.Select(node => node.Value.HighestInDocuments).Distinct().Count() > 1)
            {
                var perNode = numbers.Select(node => $"{node.Key} {node.Value.HighestInDocuments}");
                return $"Replication is not finished, RAFT in the documents: {string.Join(", ", perNode)}";
            }

            return null;
        }

        private static string Describe(Dictionary<string, ClusterTransactionCount> counts)
        {
            return string.Join(", ", counts.Select(node => $"{node.Key} {node.Value.Count}"));
        }
    }
}
