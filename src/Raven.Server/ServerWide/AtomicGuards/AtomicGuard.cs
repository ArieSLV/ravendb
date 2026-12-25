using System.Collections.Generic;
using Raven.Client;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.AtomicGuards
{
    // The guard of one document as one node holds it. A document is described in the same way: as the guard that belongs to it
    public sealed class AtomicGuard : IDynamicJson
    {
        // the id of the document in lower case, as in the storage
        public string Key;

        public string Id;

        // the Raft index of the transaction that wrote the document. 0 for a document that no cluster-wide transaction wrote
        public long Index;

        public string Expires;

        public BlittableJsonReaderObject ToCompareExchangeValue(JsonOperationContext context)
        {
            var value = new DynamicJsonValue
            {
                [Constants.CompareExchange.ObjectFieldName] = new DynamicJsonValue
                {
                    ["Id"] = Id
                }
            };

            if (Expires != null)
            {
                value[Constants.Documents.Metadata.Key] = new DynamicJsonValue
                {
                    [Constants.Documents.Metadata.Expires] = Expires
                };
            }

            return context.ReadObject(value, "atomic-guard");
        }

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Key)] = Key,
                [nameof(Id)] = Id,
                [nameof(Index)] = Index,
                [nameof(Expires)] = Expires
            };
        }
    }

    // What one node answers about its guards
    public sealed class AtomicGuardsAnswer : IDynamicJson
    {
        // everything up to this Raft index is in the answer
        public long Index;

        public List<AtomicGuard> Guards = new();

        // empty on a node without the database
        public List<AtomicGuard> Documents = new();

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Index)] = Index,
                [nameof(Guards)] = new DynamicJsonArray(Guards),
                [nameof(Documents)] = new DynamicJsonArray(Documents)
            };
        }
    }

    // The same page as one number. If all nodes have the same hash, their guards are the same
    public sealed class AtomicGuardsPageHash : IDynamicJson
    {
        public long Hash;

        public int Count;

        // the next page starts after this key. Null if this page is the last one
        public string LastKey;

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Hash)] = Hash,
                [nameof(Count)] = Count,
                [nameof(LastKey)] = LastKey
            };
        }
    }

    public sealed class AtomicGuardKeys : IDynamicJson
    {
        public List<string> Keys = new();

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Keys)] = new DynamicJsonArray(Keys)
            };
        }
    }

    // What one node answers about the count of its cluster-wide transaction documents
    public sealed class ClusterTransactionCount : IDynamicJson
    {
        public long Count;

        // Raft indexes: the last transaction that this node accepted, and the last one that it wrote to its documents
        public long LastAccepted;
        public long LastWritten;

        // the highest number in the documents of this node, also in those that came by replication. Null on a node without the database
        public long? HighestInDocuments;

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Count)] = Count,
                [nameof(LastAccepted)] = LastAccepted,
                [nameof(LastWritten)] = LastWritten,
                [nameof(HighestInDocuments)] = HighestInDocuments
            };
        }
    }
}
