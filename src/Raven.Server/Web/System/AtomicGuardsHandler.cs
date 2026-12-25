using System;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Exceptions.Database;
using Raven.Server.Documents.Operations;
using Raven.Server.Json;
using Raven.Server.Routing;
using Raven.Server.ServerWide.AtomicGuards;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Web.System
{
    // Server-wide endpoints: a node without the database has guards and a count too
    public sealed class AtomicGuardsHandler : ServerRequestHandler
    {
        // For the operator: one round of the repair
        [RavenAction("/admin/atomic-guards/repair", "POST", AuthorizationStatus.ClusterAdmin)]
        public async Task Repair()
        {
            var from = GetLongQueryString("from", required: false);
            await StartOperationAsync("Repair of atomic guards", async (_, repair, _) =>
            {
                if (from == null)
                    await repair.CompareAllAsync();
                else
                    await repair.CompareChangedAsync(from.Value);
            });
        }

        // For the operator: the last step, after the application stopped writing to this database
        [RavenAction("/admin/atomic-guards/align-counts", "POST", AuthorizationStatus.ClusterAdmin)]
        public async Task AlignCounts()
        {
            var database = GetStringQueryString("database");
            await StartOperationAsync("Alignment of the cluster-wide transaction counts", async (nodes, repair, token) =>
            {
                var alignment = new ClusterTransactionCountsAlignment(ServerStore, database, nodes, repair, token);
                await alignment.RunAsync();
            });
        }

        // The rest is what the nodes ask each other
        [RavenAction("/admin/atomic-guards/page-hash", "GET", AuthorizationStatus.ClusterAdmin)]
        public async Task PageHash()
        {
            var after = GetStringQueryString("after", required: false);
            var take = GetIntValueQueryString("take").Value;
            var reader = await CreateReaderAsync();
            await WriteAsync(reader.ReadPageHash(after, take));
        }

        [RavenAction("/admin/atomic-guards/page", "GET", AuthorizationStatus.ClusterAdmin)]
        public async Task Page()
        {
            var after = GetStringQueryString("after", required: false);
            var take = GetIntValueQueryString("take").Value;
            var reader = await CreateReaderAsync();
            await WriteAsync(reader.ReadPage(after, take));
        }

        [RavenAction("/admin/atomic-guards/changes", "GET", AuthorizationStatus.ClusterAdmin)]
        public async Task Changes()
        {
            var from = GetLongQueryString("from");
            var to = GetLongQueryString("to");
            var reader = await CreateReaderAsync();
            await WriteAsync(reader.ReadChangedKeys(from, to));
        }

        [RavenAction("/admin/atomic-guards/keys", "POST", AuthorizationStatus.ClusterAdmin)]
        public async Task Keys()
        {
            AtomicGuardKeys request;
            using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
                request = JsonDeserializationServer.AtomicGuardKeys(await context.ReadForMemoryAsync(RequestBodyStream(), "keys"));

            var reader = await CreateReaderAsync();
            await WriteAsync(await reader.ReadKeysAsync(request.Keys));
        }

        [RavenAction("/admin/atomic-guards/count", "GET", AuthorizationStatus.ClusterAdmin)]
        public async Task Count()
        {
            var reader = await CreateReaderAsync();
            await WriteAsync(await reader.ReadCountAsync());
        }

        private async Task<AtomicGuardsReader> CreateReaderAsync()
        {
            await ServerStore.Cluster.WaitForIndexNotification(GetLongQueryString("index"));
            return new AtomicGuardsReader(ServerStore, GetStringQueryString("database"));
        }

        private async Task StartOperationAsync(string description, Func<AtomicGuardsNodes, AtomicGuardsRepair, CancellationToken, Task> run)
        {
            var database = GetStringQueryString("database");
            if (ServerStore.Cluster.DatabaseExists(database) == false)
                DatabaseDoesNotExistException.Throw(database);

            var token = CreateBackgroundOperationToken();
            var operationId = ServerStore.Operations.GetNextOperationId();
            _ = ServerStore.Operations.AddLocalOperation(operationId, OperationType.AtomicGuardsRepair, $"{description}: {database}", detailedDescription: null, async onProgress =>
            {
                using (var nodes = new AtomicGuardsNodes(ServerStore, database, token.Token))
                {
                    var repair = new AtomicGuardsRepair(ServerStore, database, nodes, onProgress, token.Token);
                    await run(nodes, repair, token.Token);
                    return repair.Result;
                }
            }, token: token);

            using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            await using (var writer = new AsyncBlittableJsonTextWriter(context, ResponseBodyStream()))
                writer.WriteOperationIdAndNodeTag(context, operationId, ServerStore.NodeTag);
        }

        private async Task WriteAsync(IDynamicJson answer)
        {
            using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            await using (var writer = new AsyncBlittableJsonTextWriter(context, ResponseBodyStream()))
                context.Write(writer, answer.ToJson());
        }
    }
}
