using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Commands
{
    // A Raft command that corrects what the nodes keep for the cluster-wide transactions of one database
    public abstract class AtomicGuardsCommand : CommandBase
    {
        public string Database;

        protected AtomicGuardsCommand()
        {
        }

        protected AtomicGuardsCommand(string database, string uniqueRequestId) : base(uniqueRequestId)
        {
            Database = database;
        }

        public abstract void Execute(ClusterOperationContext context);

        public override DynamicJsonValue ToJson(JsonOperationContext context)
        {
            var json = base.ToJson(context);
            json[nameof(Database)] = Database;
            return json;
        }
    }
}
