using System;
using System.Collections.Generic;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Conventions;
using Raven.Client.Http;
using Raven.Client.Json;
using Raven.Server.Json;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.AtomicGuards
{
    // Asks every node of the cluster the same question. An answer is complete only if every node gave one
    public sealed class AtomicGuardsNodes : IDisposable
    {
        private readonly ServerStore _server;
        private readonly string _database;
        private readonly CancellationToken _token;
        private readonly Dictionary<string, ClusterRequestExecutor> _executors = new();

        // The nodes answer after they applied this Raft index
        public long MinIndex;

        public AtomicGuardsNodes(ServerStore server, string database, CancellationToken token)
        {
            _server = server;
            _database = database;
            _token = token;
            MinIndex = server.LastRaftCommitIndex;

            foreach (var (tag, url) in server.GetClusterTopology().AllNodes)
            {
                var executor = ClusterRequestExecutor.CreateForShortTermUse(url, server.Server.Certificate.ClientCertificate, DocumentConventions.DefaultForServer);
                executor.DefaultTimeout = TimeSpan.FromMinutes(1);
                _executors.Add(tag, executor);
            }
        }

        public Task<Dictionary<string, AtomicGuardsPageHash>> ReadPageHashAsync(string after, int take)
        {
            return AskAsync($"page-hash?after={Uri.EscapeDataString(after ?? "")}&take={take}", JsonDeserializationServer.AtomicGuardsPageHash);
        }

        public Task<Dictionary<string, AtomicGuardsAnswer>> ReadPageAsync(string after, int take)
        {
            return AskAsync($"page?after={Uri.EscapeDataString(after ?? "")}&take={take}", JsonDeserializationServer.AtomicGuardsAnswer);
        }

        public Task<Dictionary<string, AtomicGuardKeys>> ReadChangedKeysAsync(long from, long to)
        {
            return AskAsync($"changes?from={from}&to={to}", JsonDeserializationServer.AtomicGuardKeys);
        }

        public Task<Dictionary<string, AtomicGuardsAnswer>> ReadKeysAsync(AtomicGuardKeys keys)
        {
            return AskAsync("keys?", JsonDeserializationServer.AtomicGuardsAnswer, keys.ToJson());
        }

        public Task<Dictionary<string, ClusterTransactionCount>> ReadCountsAsync()
        {
            return AskAsync("count?", JsonDeserializationServer.ClusterTransactionCount);
        }

        private async Task<Dictionary<string, T>> AskAsync<T>(string question, Func<BlittableJsonReaderObject, T> convert, DynamicJsonValue body = null)
        {
            var path = $"/admin/atomic-guards/{question}&database={Uri.EscapeDataString(_database)}&index={MinIndex}";
            var running = new Dictionary<string, Task<T>>();
            foreach (var tag in _executors.Keys)
                running.Add(tag, AskNodeAsync(tag, new QuestionCommand<T>(path, convert, body)));

            await Task.WhenAll(running.Values);

            var answers = new Dictionary<string, T>();
            foreach (var (tag, task) in running)
                answers.Add(tag, await task);

            return answers;
        }

        private async Task<T> AskNodeAsync<T>(string tag, QuestionCommand<T> command)
        {
            try
            {
                using (_server.ContextPool.AllocateOperationContext(out JsonOperationContext context))
                    await _executors[tag].ExecuteAsync(command, context, token: _token);

                return command.Result;
            }
            catch (Exception e) when (_token.IsCancellationRequested == false)
            {
                throw new InvalidOperationException($"Node {tag} did not answer: {e.Message}", e);
            }
        }

        public void Dispose()
        {
            foreach (var executor in _executors.Values)
                executor.Dispose();
        }

        private sealed class QuestionCommand<T> : RavenCommand<T>
        {
            private readonly string _path;
            private readonly Func<BlittableJsonReaderObject, T> _convert;
            private readonly DynamicJsonValue _body;

            public QuestionCommand(string path, Func<BlittableJsonReaderObject, T> convert, DynamicJsonValue body)
            {
                _path = path;
                _convert = convert;
                _body = body;
            }

            public override bool IsReadRequest => false; // never from a cache

            public override HttpRequestMessage CreateRequest(JsonOperationContext context, ServerNode node, out string url)
            {
                url = node.Url + _path;
                if (_body == null)
                    return new HttpRequestMessage { Method = HttpMethod.Get };

                return new HttpRequestMessage
                {
                    Method = HttpMethod.Post,
                    Content = new BlittableJsonContent(async stream => await context.WriteAsync(stream, context.ReadObject(_body, "question")), DocumentConventions.DefaultForServer)
                };
            }

            public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
            {
                Result = _convert(response);
            }
        }
    }
}
