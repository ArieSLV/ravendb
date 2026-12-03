using System.Collections;
using System.Collections.Generic;
using System.Dynamic;
using System.Linq;
using Sparrow.Json;

namespace Raven.Server.Documents.Indexes.Static.Linq
{
    public static partial class DynamicEnumerable
    {
        // A cast or assignment uses the original C# conversion for text. A LINQ callback can enumerate its characters.
        public static dynamic PrepareSequenceConversion(object source) =>
            source is string or LazyStringValue ? source : PrepareSourceForObjectDelegate(source);

        public static dynamic PrepareSourceForObjectDelegate(object source)
        {
            if (source is IEnumerable<object> or IDynamicMetaObjectProvider)
                return source;

            return source is IEnumerable sequence
                ? Enumerable.Cast<object>(sequence)
                : source;
        }
    }
}
