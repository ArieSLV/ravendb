using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;

namespace Raven.Server.Documents.Indexes.Static.Linq
{
    public static partial class DynamicEnumerable
    {
        public static IOrderedEnumerable<dynamic> OrderBy<TSource, TKey>(IEnumerable<TSource> source, Func<TSource, TKey> keySelector, IComparer<TKey> comparer)
        {
            return new DynamicArray(Enumerable.OrderBy(source, keySelector, GetOrderingComparer(comparer)));
        }

        public static IOrderedEnumerable<dynamic> OrderBy(IEnumerable source, Func<dynamic, dynamic> keySelector)
        {
            return new DynamicArray(Enumerable.OrderBy(source.Cast<dynamic>(), keySelector, GetOrderingComparer<dynamic>(null)));
        }

        public static IOrderedEnumerable<dynamic> OrderBy(IEnumerable source, Func<dynamic, dynamic> keySelector, object comparer)
        {
            return (IOrderedEnumerable<dynamic>)AsDynamicArray(source).OrderBy(keySelector, (IComparer)comparer);
        }

        // Expression trees cannot omit optional arguments, so the two-argument LINQ shape has its own overload.
        public static IOrderedEnumerable<TSource> OrderByWithDefaultComparer<TSource, TKey>(IEnumerable<TSource> source, Func<TSource, TKey> keySelector)
        {
            return OrderByWithDefaultComparer(source, keySelector, null);
        }

        public static IOrderedEnumerable<TSource> OrderByWithDefaultComparer<TSource, TKey>(IEnumerable<TSource> source, Func<TSource, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Enumerable.OrderBy(source, keySelector, GetOrderingComparer(comparer));
        }

        public static IOrderedEnumerable<dynamic> OrderByDescending<TSource, TKey>(IEnumerable<TSource> source, Func<TSource, TKey> keySelector, IComparer<TKey> comparer)
        {
            return new DynamicArray(Enumerable.OrderByDescending(source, keySelector, GetOrderingComparer(comparer)));
        }

        public static IOrderedEnumerable<dynamic> OrderByDescending(IEnumerable source, Func<dynamic, dynamic> keySelector)
        {
            return new DynamicArray(Enumerable.OrderByDescending(source.Cast<dynamic>(), keySelector, GetOrderingComparer<dynamic>(null)));
        }

        public static IOrderedEnumerable<dynamic> OrderByDescending(IEnumerable source, Func<dynamic, dynamic> keySelector, object comparer)
        {
            return (IOrderedEnumerable<dynamic>)AsDynamicArray(source).OrderByDescending(keySelector, (IComparer)comparer);
        }

        public static IOrderedEnumerable<TSource> OrderByDescendingWithDefaultComparer<TSource, TKey>(IEnumerable<TSource> source, Func<TSource, TKey> keySelector)
        {
            return OrderByDescendingWithDefaultComparer(source, keySelector, null);
        }

        public static IOrderedEnumerable<TSource> OrderByDescendingWithDefaultComparer<TSource, TKey>(IEnumerable<TSource> source, Func<TSource, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Enumerable.OrderByDescending(source, keySelector, GetOrderingComparer(comparer));
        }

        public static IOrderedEnumerable<TSource> ThenByWithDefaultComparer<TSource, TKey>(IOrderedEnumerable<TSource> source, Func<TSource, TKey> keySelector)
        {
            return ThenByWithDefaultComparer(source, keySelector, null);
        }

        public static IOrderedEnumerable<TSource> ThenByWithDefaultComparer<TSource, TKey>(IOrderedEnumerable<TSource> source, Func<TSource, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Enumerable.ThenBy(source, keySelector, GetOrderingComparer(comparer));
        }

        public static IOrderedEnumerable<TSource> ThenByDescendingWithDefaultComparer<TSource, TKey>(IOrderedEnumerable<TSource> source, Func<TSource, TKey> keySelector)
        {
            return ThenByDescendingWithDefaultComparer(source, keySelector, null);
        }

        public static IOrderedEnumerable<TSource> ThenByDescendingWithDefaultComparer<TSource, TKey>(IOrderedEnumerable<TSource> source, Func<TSource, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Enumerable.ThenByDescending(source, keySelector, GetOrderingComparer(comparer));
        }

        internal static IComparer<TKey> GetOrderingComparer<TKey>(IComparer<TKey> comparer)
        {
            if (typeof(TKey) == typeof(object))
                return comparer == null || ReferenceEquals(comparer, Comparer<object>.Default) ? (IComparer<TKey>)(object)DefaultObjectComparer.Instance : comparer;

            return comparer;
        }

        // CLR null precedes Raven null sentinels, which precede ordinary values.
        private sealed class DefaultObjectComparer : IComparer<object>
        {
            public static readonly DefaultObjectComparer Instance = new();

            public int Compare(object x, object y)
            {
                if (x is DynamicNullObject)
                    return y is DynamicNullObject ? 0 : y is null ? 1 : -1;

                if (y is DynamicNullObject)
                    return x is null ? -1 : 1;

                return Comparer<object>.Default.Compare(x, y);
            }
        }

        private static DynamicArray AsDynamicArray(IEnumerable source)
        {
            if (source is DynamicArray dynamicArray)
                return dynamicArray;

            return new DynamicArray(source);
        }
    }
}
