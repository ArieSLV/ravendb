using System.Collections;
using System.Collections.Generic;
using System.Dynamic;
using System.Linq;
using Sparrow.Json;

namespace Raven.Server.Documents.Indexes.Static.Linq
{
    public static partial class DynamicEnumerable
    {
        // The native LINQ overloads have already had the opportunity to bind text as IEnumerable<char>.
        public static IEnumerable<object> LinqFallbackObjects(IEnumerable source) => source switch
        {
            null => null,
            string or LazyStringValue => (IEnumerable<object>)(dynamic)source,
            _ => Enumerable.Cast<object>(source)
        };

        public static IEnumerable<dynamic> BoundaryObjects(object source) => source switch
        {
            null => null,
            IEnumerable<object> values => values,
            IEnumerable values => LinqFallbackObjects(values),
            // Dynamic objects outside the sequence contracts retain their explicit conversion.
            IDynamicMetaObjectProvider => (IEnumerable<object>)(dynamic)source,
            _ => Enumerable.Cast<object>((IEnumerable)source)
        };

        // A query source enumerates its elements, including the characters of a string.
        public static IEnumerable<dynamic> EnumerateObjects(object source) => source is IEnumerable values
            ? Enumerable.Cast<object>(values)
            : BoundaryObjects(source);
    }
}
