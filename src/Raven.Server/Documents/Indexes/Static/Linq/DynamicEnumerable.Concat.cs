using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using JetBrains.Annotations;
using Sparrow.Json;

namespace Raven.Server.Documents.Indexes.Static.Linq
{
    public static partial class DynamicEnumerable
    {
        public static IEnumerable<dynamic> Concat(object source, object other)
        {
            return new DynamicArray(Enumerable.Concat(ConcatOperand(source), ConcatOperand(other)));
        }

        // The released cast passes null through so Enumerable reports its own operand name; value sequences still widen.
        private static IEnumerable<object> ConcatOperand(object value) =>
            value as IEnumerable<object> ?? (value is IEnumerable sequence ? sequence.Cast<object>() : (IEnumerable<object>)value);

        public static IEnumerable<TSource> ConcatFromEnumerable<TSource>(IEnumerable<TSource> first, IEnumerable<TSource> second)
        {
            return Enumerable.Concat(first, second);
        }

        public static IEnumerable<object> ConcatFromEnumerable(IDynamicSequence first, IEnumerable<object> second)
        {
            return ConcatDynamicArray(first, second);
        }

        public static IEnumerable<object> ConcatFromEnumerable(IEnumerable<object> first, IDynamicSequence second)
        {
            return ConcatDynamicArray(first, second);
        }

        // Without this overload, the two mixed overloads would be ambiguous for two marked operands.
        public static IEnumerable<object> ConcatFromEnumerable(IDynamicSequence first, IDynamicSequence second)
        {
            return ConcatDynamicArray(first, second);
        }

        [UsedImplicitly(Reason = "The return value is consumed by generated index code.")]
        public static IEnumerable<dynamic> ConcatFromEnumerable(object first, object second)
        {
            // Text and scalar operands keep the released binding error instead of being split into characters.
            if (first is not IEnumerable || second is not IEnumerable || first is string or LazyStringValue || second is string or LazyStringValue)
                return Enumerable.Concat((dynamic)first, (dynamic)second);

            return ConcatDynamicArray(ConcatOperand(first), ConcatOperand(second));
        }

        // Unwrapping lets Enumerable use the counts and CopyTo of collection operands instead of enumerating them through the wrapper.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int CountFromEnumerable(IEnumerable<object> source)
        {
            return Enumerable.Count(ConcatenatedArray.Unwrap(source));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int CountFromEnumerable<TSource>(IEnumerable<TSource> source)
        {
            return Enumerable.Count(source);
        }

        public static int CountFromEnumerable(object source)
        {
            // ReSharper disable once PossibleInvalidCastException
            return CountFromEnumerable(source as IEnumerable<object> ?? (IEnumerable<object>)(dynamic)source);
        }

        // Reassigning the parameter would lose its exact type after inlining, and the JIT would no longer fold the collection checks.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static TSource[] ToArrayFromEnumerable<TSource>(IEnumerable<TSource> source)
        {
            if (source is ConcatenatedArray concatenated)
                return Enumerable.ToArray((IEnumerable<TSource>)ConcatenatedArray.Unwrap(concatenated));

            return Enumerable.ToArray(source);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static List<TSource> ToListFromEnumerable<TSource>(IEnumerable<TSource> source)
        {
            if (source is ConcatenatedArray concatenated)
                return Enumerable.ToList((IEnumerable<TSource>)ConcatenatedArray.Unwrap(concatenated));

            return Enumerable.ToList(source);
        }

        private static IEnumerable<object> ConcatDynamicArray(IEnumerable<object> first, IEnumerable<object> second)
        {
            return new ConcatenatedArray(Enumerable.Concat(ConcatenatedArray.Unwrap(first), ConcatenatedArray.Unwrap(second)));
        }

        // A common marker for DynamicArray and DynamicNullObject keeps the overloads unambiguous for a literal null.
        public interface IDynamicSequence : IEnumerable<object>
        {
        }

        // Preserve CLR elements: DynamicArray's normal enumeration can turn date strings into DateTime.
        private sealed class ConcatenatedArray : DynamicArray
        {
            public ConcatenatedArray(IEnumerable<object> values) : base(values)
            {
            }

            private protected override object ElementAtIndex(int index) => _inner.ElementAt(index);

            private protected override IEnumerator<object> EnumerateElements() => _inner.GetEnumerator();

            private protected override DynamicArray Derive(IEnumerable<object> elements) => new ConcatenatedArray(elements);

            public static IEnumerable<object> Unwrap(IEnumerable<object> source) =>
                source is ConcatenatedArray concatenatedArray
                    ? concatenatedArray._inner
                    : source;
        }
    }
}
