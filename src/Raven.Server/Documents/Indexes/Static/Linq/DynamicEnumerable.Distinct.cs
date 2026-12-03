using System.Collections;
using System.Collections.Generic;
using System.Linq;

namespace Raven.Server.Documents.Indexes.Static.Linq
{
    public static partial class DynamicEnumerable
    {
        // Tuple overloads let the first semantic pass bind generated calls while preserving a CLR source
        // element type. Direct callers and calls without a binding also execute these fallback implementations.
        public static IEnumerable<TSource> DistinctFromEnumerable<TSource>((IEnumerable<TSource> Source, IEqualityComparer<TSource> Comparer) arguments)
        {
            return Enumerable.Distinct(arguments.Source, arguments.Comparer);
        }

        public static IEnumerable<dynamic> DistinctFromEnumerable((object Source, object Comparer) arguments)
        {
            object distinct = DynamicDistinctFromEnumerable(arguments);
            return DistinctResultAsObjects(distinct);
        }

        public static IEnumerable<dynamic> DistinctResultAsObjects(object distinct)
        {
            return distinct as IEnumerable<object> ?? Enumerable.Cast<object>((IEnumerable)distinct);
        }

        // The object fallback binds Distinct at runtime before exposing its result as objects.
        public static dynamic DynamicDistinctFromEnumerable((object Source, object Comparer) arguments)
        {
            return Enumerable.Distinct((dynamic)arguments.Source, (dynamic)arguments.Comparer);
        }

        public static IEnumerable<TSource> DistinctFromEnumerableComparerFirst<TSource>((IEqualityComparer<TSource> Comparer, IEnumerable<TSource> Source) arguments)
        {
            return DistinctFromEnumerable((arguments.Source, arguments.Comparer));
        }

        public static IEnumerable<dynamic> DistinctFromEnumerableComparerFirst((object Comparer, object Source) arguments)
        {
            return DistinctFromEnumerable((arguments.Source, arguments.Comparer));
        }

    }
}
