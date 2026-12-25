using System.Collections.Generic;
using System.Linq;

namespace Raven.Server.ServerWide.AtomicGuards
{
    // Everything the cluster holds for one document: its guard on every node, and the document on the nodes with the database.
    // What is missing on a node is null
    public sealed class AtomicGuardCopies
    {
        private readonly List<AtomicGuard> _guards;
        private readonly List<AtomicGuard> _documents;

        public AtomicGuardCopies(List<AtomicGuard> guards, List<AtomicGuard> documents)
        {
            _guards = guards;
            _documents = documents;
        }

        // The rule: the guard says the same as the newest document. Without a document of a cluster-wide transaction the newest guard stays
        public AtomicGuard ChooseRight()
        {
            var document = Newest(_documents);
            if (document != null && document.Index > 0)
                return document;

            return Newest(_guards);
        }

        public bool AreGuardsEqual()
        {
            var first = _guards[0];
            foreach (var guard in _guards)
            {
                if (guard?.Index != first?.Index || guard?.Expires != first?.Expires)
                    return false;
            }

            return true;
        }

        private static AtomicGuard Newest(List<AtomicGuard> copies)
        {
            return copies.Where(copy => copy != null).MaxBy(copy => copy.Index);
        }

        public override string ToString()
        {
            return $"guards {Describe(_guards)}, documents {Describe(_documents)}";
        }

        private static string Describe(List<AtomicGuard> copies)
        {
            return string.Join("/", copies.Select(copy => copy?.Index.ToString() ?? "none"));
        }
    }
}
