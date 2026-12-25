using System;
using Raven.Client.Documents.Operations;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.AtomicGuards
{
    // What the operator sees, while the operation runs and at its end
    public sealed class AtomicGuardsResult : IOperationResult, IOperationProgress
    {
        public string Message { get; set; }

        // how far the comparison is: the last key, or the last Raft index
        public string ComparedUpTo;

        public long Compared;
        public long Repaired;

        // the next round starts from here
        public long NextFrom;

        // why the operation does not go on at the moment
        public string LastError;

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue(GetType())
            {
                [nameof(Message)] = Message,
                [nameof(ComparedUpTo)] = ComparedUpTo,
                [nameof(Compared)] = Compared,
                [nameof(Repaired)] = Repaired,
                [nameof(NextFrom)] = NextFrom,
                [nameof(LastError)] = LastError
            };
        }

        IOperationProgress IOperationProgress.Clone() => (AtomicGuardsResult)MemberwiseClone();

        bool IOperationResult.ShouldPersist => false;
        bool IOperationResult.CanMerge => false;
        bool IOperationProgress.CanMerge => false;
        void IOperationResult.MergeWith(IOperationResult result) => throw new NotSupportedException();
        void IOperationProgress.MergeWith(IOperationProgress progress) => throw new NotSupportedException();
    }
}
