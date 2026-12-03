using System;
using System.Collections;
using System.Collections.Generic;
using System.Dynamic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using JetBrains.Annotations;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Indexes.Static.Linq;
using Raven.Server.Utils;
using Sparrow.Json;

namespace Raven.Server.Documents.Indexes.Static
{
    // Declaring non-generic comparer overloads on the base gives the typed overloads on DynamicArray priority.
    // A customer extension can still bind when its argument is an option such as a culture name.
    public abstract class DynamicOrderingFallback : DynamicObject
    {
        private protected DynamicOrderingFallback()
        {
        }

        public abstract IOrderedEnumerable<object> OrderBy(Func<dynamic, dynamic> comparable, IComparer comparer);
        public abstract IOrderedEnumerable<object> OrderByDescending(Func<dynamic, dynamic> comparable, IComparer comparer);
        public abstract IEnumerable<dynamic> ThenBy(Func<dynamic, dynamic> comparable, IComparer comparer);
        public abstract IEnumerable<dynamic> ThenByDescending(Func<dynamic, dynamic> keySelector, IComparer comparer);
    }

    public partial class DynamicArray : DynamicOrderingFallback, IOrderedEnumerable<object>, DynamicEnumerable.IDynamicSequence
    {
        private protected readonly IEnumerable<object> _inner;

        public DynamicArray(IEnumerable inner)
            : this(inner.Cast<object>())
        {
        }

        public DynamicArray([NoEnumeration] IEnumerable<object> inner)
        {
            _inner = inner;
        }

        public dynamic Get(params int[] indexes)
        {
            if (indexes == null)
                return DynamicNullObject.Null;

            dynamic val = this;
            foreach (int index in indexes)
            {
                val = val[index];
            }
            return val;
        }

        public override bool TryGetMember(GetMemberBinder binder, out object result)
        {
            const string lengthName = "Length";
            const string countName = "Count";

            if (string.CompareOrdinal(binder.Name, lengthName) == 0 ||
                string.CompareOrdinal(binder.Name, countName) == 0)
            {
                result = _inner.Count();
                return true;
            }

            result = null;
            return false;
        }

        public override bool TryGetIndex(GetIndexBinder binder, object[] indexes, out object result)
        {
            if (indexes == null)
            {
                result = DynamicNullObject.Null;
                return true;
            }
            if (indexes.Length != 1)
            {
                var ints = new int[indexes.Length];
                for (int j = 0; j < indexes.Length; j++)
                {
                    if (indexes[j] is int num)
                        ints[j] = num;
                }
                result = Get(ints);
                return true;
            }

            if (!(indexes[0] is int i))
                i = Convert.ToInt32(indexes[0]);

            result = ElementAtIndex(i);
            return true;
        }

        // Indexed elements follow the sequence's materialization policy.
        private protected virtual object ElementAtIndex(int index) => TypeConverter.ToDynamicType(_inner.ElementAt(index));

        public override bool TryConvert(ConvertBinder binder, out object result)
        {
            if (binder.ReturnType.IsArray)
            {
                var elementType = binder.ReturnType.GetElementType();
                var count = _inner.Count();
                var array = Array.CreateInstance(elementType, count);

                for (var i = 0; i < count; i++)
                {
                    var item = _inner.ElementAt(i);
                    if (elementType == typeof(string) && (item is LazyStringValue || item is LazyCompressedStringValue))
                        array.SetValue(item.ToString(), i);
                    else
                        array.SetValue(Convert.ChangeType(item, elementType), i);
                }

                result = array;

                return true;
            }

            return base.TryConvert(binder, out result);
        }

        public dynamic this[int i]
        {
            get { return ElementAt(i); }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IEnumerator<object> GetEnumerator() => EnumerateElements();

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        IEnumerator IEnumerable.GetEnumerator() => EnumerateElements();

        private protected virtual IEnumerator<object> EnumerateElements()
        {
            if (_inner is BlittableJsonReaderArray array)
                return new DynamicArrayIterator<BlittableJsonReaderArray.BlittableJsonArrayEnumerator>(array.Items);

            var enumerator = _inner.GetEnumerator();
            switch (enumerator)
            {
                case BlittableJsonReaderArray.BlittableJsonArrayEnumerator bjae:
                    return new DynamicArrayIterator<BlittableJsonReaderArray.BlittableJsonArrayEnumerator>(bjae);
            }
            return new DynamicArrayIterator(enumerator);
        }

        // Operations that retain existing elements also retain their materialization policy.
        private protected virtual DynamicArray Derive(IEnumerable<object> elements) => new DynamicArray(elements);


        public int Count() => _inner.Count();

        public int Count(Func<dynamic, bool> predicate) => Enumerable.Count(this, predicate);

        public dynamic Any()
        {
            return Enumerable.Any(this);
        }

        public dynamic Any(Func<dynamic, bool> predicate)
        {
            return Enumerable.Any(this, predicate);
        }

        public dynamic All(Func<dynamic, bool> predicate)
        {
            return Enumerable.All(this, predicate);
        }

        public int FindIndex(Predicate<dynamic> match)
        {
            var items = Enumerable.ToList(this);
            return items.FindIndex(match);
        }

        public int FindIndex(int startIndex, Predicate<dynamic> match)
        {
            var items = Enumerable.ToList(this);
            return items.FindIndex(startIndex, match);
        }

        public int FindIndex(int startIndex, int count, Predicate<dynamic> match)
        {
            var items = Enumerable.ToList(this);
            return items.FindIndex(startIndex, count, match);
        }

        public int FindLastIndex(Predicate<dynamic> match)
        {
            var items = Enumerable.ToList(this);
            return items.FindLastIndex(match);
        }

        public int FindLastIndex(int startIndex, Predicate<dynamic> match)
        {
            var items = Enumerable.ToList(this);
            return items.FindLastIndex(startIndex, match);
        }

        public int FindLastIndex(int startIndex, int count, Predicate<dynamic> match)
        {
            var items = Enumerable.ToList(this);
            return items.FindLastIndex(startIndex, count, match);
        }

        public dynamic First()
        {
            return Enumerable.First(this);
        }

        public dynamic First(Func<dynamic, bool> predicate)
        {
            return Enumerable.First(this, predicate);
        }

        public dynamic FirstOrDefault()
        {
            return Enumerable.FirstOrDefault(this) ?? DynamicNullObject.Null;
        }

        public dynamic FirstOrDefault(Func<dynamic, bool> predicate)
        {
            return Enumerable.FirstOrDefault(this, predicate) ?? DynamicNullObject.Null;
        }

        public dynamic Single()
        {
            return Enumerable.Single(this);
        }

        public dynamic Single(Func<dynamic, bool> predicate)
        {
            return Enumerable.Single(this, predicate);
        }

        public dynamic SingleOrDefault()
        {
            return Enumerable.SingleOrDefault(this) ?? DynamicNullObject.Null;
        }

        public dynamic SingleOrDefault(Func<dynamic, bool> predicate)
        {
            return Enumerable.SingleOrDefault(this, predicate) ?? DynamicNullObject.Null;
        }

        public bool Contains(object item)
        {
            return Contains(item, enumerableOrigin: false);
        }

        internal bool ContainsFromEnumerable(object item)
        {
            return Contains(item, enumerableOrigin: true);
        }

        private bool Contains(object item, bool enumerableOrigin)
        {
            if (item is char character && this is not ICollection<object>)
                return ContainsCharacter(character, item, enumerableOrigin);

            object itemToWorkOn = InternalConvert(item);

            if (_inner is BlittableJsonReaderArray values && GetType() == typeof(DynamicArray))
            {
                // Stored nulls are enumerated as DynamicNullObject, so the stored-array loop keeps its sentinel.
                itemToWorkOn ??= DynamicNullObject.Null;
                var enumerator = new DynamicArrayIterator<BlittableJsonReaderArray.BlittableJsonArrayEnumerator>(values.Items);
                try
                {
                    while (enumerator.MoveNext())
                    {
                        if (EqualsBlittableValue(enumerator.Current, itemToWorkOn))
                            return true;
                    }

                    return false;
                }
                finally
                {
                    enumerator.Dispose();
                }
            }

            if (this is not ICollection<object> && DefaultElementRule.TryCreate(item, itemToWorkOn, enumerableOrigin, out var rule))
            {
                foreach (object value in (IEnumerable<object>)this)
                {
                    if (rule.Matches(value))
                        return true;
                }

                return false;
            }

            if (this is not ICollection<object> && itemToWorkOn is string or LazyStringValue or LazyCompressedStringValue)
                return DynamicEnumerable.ContainsBlittableTextOrNull(this, itemToWorkOn, useCollectionFastPath: false);

            return Enumerable.Contains(this, itemToWorkOn);
        }

        // Membership and positions share the original/converted needle rule without normalizing the sequence.
        private readonly struct DefaultElementRule
        {
            private readonly object _original;
            private readonly object _converted;
            private readonly Type _originalType;
            private readonly Type _convertedType;
            private readonly bool _isNull;
            private readonly bool _enumerableOrigin;

            private DefaultElementRule(object original, object converted, bool isNull, bool enumerableOrigin)
            {
                _original = original;
                _converted = converted;
                _isNull = isNull;
                _enumerableOrigin = enumerableOrigin;
                _originalType = isNull ? null : original.GetType();
                _convertedType = isNull ? null : converted.GetType();
            }

            public static bool TryCreate(object original, object converted, bool enumerableOrigin, out DefaultElementRule rule)
            {
                bool isNull = converted is null or DynamicNullObject;
                if (isNull || original != null && ReferenceEquals(original, converted) == false)
                {
                    rule = new DefaultElementRule(original, converted, isNull, enumerableOrigin);
                    return true;
                }

                rule = default;
                return false;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool Matches(object value)
            {
                if (_isNull)
                    return value is null or DynamicNullObject;

                Type valueType = value?.GetType();
                object target = valueType == _convertedType || value is LazyNumberValue ? _converted :
                    valueType == _originalType || _enumerableOrigin ? _original : _converted;
                return EqualityComparer<object>.Default.Equals(value, target);
            }
        }

        private bool ContainsCharacter(char character, object original, bool enumerableOrigin)
        {
            string value = null;
            using IEnumerator<object> enumerator = ((IEnumerable<object>)this).GetEnumerator();
            if (enumerator.MoveNext() == false)
                return false;

            Span<byte> utf8Character = stackalloc byte[Sparrow.Encodings.Utf8.GetMaxByteCount(1)];
            int byteCount = -1;
            do
            {
                object item = enumerator.Current;
                if (item is LazyStringValue { HasStringValue: false, IsDisposed: false } text)
                {
                    if (byteCount < 0)
                        byteCount = GetUtf8Character(character, utf8Character);

                    if (byteCount > 0 && text.Size == byteCount && utf8Character.Slice(0, byteCount).SequenceEqual(text.AsReadOnlySpan()))
                        return true;
                }
                else if (enumerableOrigin && item is not LazyStringValue && item is not LazyCompressedStringValue)
                {
                    if (EqualityComparer<object>.Default.Equals(item, original))
                        return true;
                }
                else if (Equals(item, value ??= character.ToString()) || item is char other && other == character)
                    return true;
            } while (enumerator.MoveNext());

            return false;
        }

        public bool Contains(object item, IEqualityComparer comparer)
        {
            return Contains(item, comparer, enumerableOrigin: false);
        }

        internal bool ContainsFromEnumerable(object item, IEqualityComparer comparer)
        {
            return Contains(item, comparer, enumerableOrigin: true);
        }

        private bool Contains(object item, IEqualityComparer comparer, bool enumerableOrigin)
        {
            // An explicit null or default comparer uses enumerable membership. A char needle matches one-character stored text
            // and compares as a char against CLR elements. Other object comparers receive the original needle and enumerated elements.
            if (comparer is null or IEqualityComparer<object>)
                return DynamicEnumerable.Contains(this, item, (IEqualityComparer<object>)comparer);

            var isCompareCharacters = comparer is IEqualityComparer<char>;
            if (isCompareCharacters == false && IsTextEqualityComparer(comparer))
            {
                IEnumerable<object> source = SourceBeforeConversion();
                // Only the instance text comparison treats a character needle as its string.
                object text = enumerableOrigin == false && item is char character ? character.ToString() : item;
                return ContainsText(source ?? this, text, comparer, convertElements: source != null);
            }

            foreach (object value in (IEnumerable<object>)this)
            {
                if (comparer.Equals(ConvertComparerValue(value, isCompareCharacters), ConvertComparerValue(item, isCompareCharacters)))
                    return true;
            }

            return false;
        }

        public int Sum(Func<dynamic, int> selector)
        {
            return Enumerable.Sum(this, selector);
        }

        public int? Sum(Func<dynamic, int?> selector)
        {
            return Enumerable.Sum(this, selector) ?? DynamicNullObject.Null;
        }

        public long Sum(Func<dynamic, long> selector)
        {
            return Enumerable.Sum(this, selector);
        }

        public long? Sum(Func<dynamic, long?> selector)
        {
            return Enumerable.Sum(this, selector) ?? DynamicNullObject.Null;
        }

        public float Sum(Func<dynamic, float> selector)
        {
            return Enumerable.Sum(this, selector);
        }

        public float? Sum(Func<dynamic, float?> selector)
        {
            return Enumerable.Sum(this, selector) ?? DynamicNullObject.Null;
        }

        public double Sum(Func<dynamic, double> selector)
        {
            return Enumerable.Sum(this, selector);
        }

        public double? Sum(Func<dynamic, double?> selector)
        {
            return Enumerable.Sum(this, selector) ?? DynamicNullObject.Null;
        }

        public decimal Sum(Func<dynamic, decimal> selector)
        {
            return Enumerable.Sum(this, selector);
        }

        public decimal? Sum(Func<dynamic, decimal?> selector)
        {
            return Enumerable.Sum(this, selector) ?? DynamicNullObject.Null;
        }

        public dynamic Min()
        {
            return Enumerable.Min(this) ?? DynamicNullObject.Null;
        }

        public dynamic Min<TResult>(Func<dynamic, TResult> selector)
        {
            var result = Enumerable.Min(this, selector);

            if (result == null)
                return DynamicNullObject.Null;

            return result;
        }

        public dynamic Max()
        {
            return Enumerable.Max(this) ?? DynamicNullObject.Null;
        }

        public dynamic Max<TResult>(Func<dynamic, TResult> selector)
        {
            var result = Enumerable.Max(this, selector);

            if (result == null)
                return DynamicNullObject.Null;

            return result;
        }

        public double Average(Func<dynamic, int> selector)
        {
            return Enumerable.Average(this, selector);
        }

        public double? Average(Func<dynamic, int?> selector)
        {
            return Enumerable.Average(this, selector) ?? DynamicNullObject.Null;
        }

        public double Average(Func<dynamic, long> selector)
        {
            return Enumerable.Average(this, selector);
        }

        public double? Average(Func<dynamic, long?> selector)
        {
            return Enumerable.Average(this, selector) ?? DynamicNullObject.Null;
        }

        public float Average(Func<dynamic, float> selector)
        {
            return Enumerable.Average(this, selector);
        }

        public float? Average(Func<dynamic, float?> selector)
        {
            return Enumerable.Average(this, selector) ?? DynamicNullObject.Null;
        }

        public double Average(Func<dynamic, double> selector)
        {
            return Enumerable.Average(this, selector);
        }

        public double? Average(Func<dynamic, double?> selector)
        {
            return Enumerable.Average(this, selector) ?? DynamicNullObject.Null;
        }

        public decimal Average(Func<dynamic, decimal> selector)
        {
            return Enumerable.Average(this, selector);
        }

        public decimal? Average(Func<dynamic, decimal?> selector)
        {
            return Enumerable.Average(this, selector) ?? DynamicNullObject.Null;
        }

        public IEnumerable<dynamic> OrderBy(Func<dynamic, dynamic> comparable)
        {
            return OrderBy(comparable, (IComparer)null);
        }

        public IOrderedEnumerable<object> OrderBy<TKey>(Func<object, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Derive(Enumerable.OrderBy(this, keySelector, DynamicEnumerable.GetOrderingComparer(comparer)));
        }

        public sealed override IOrderedEnumerable<object> OrderBy(Func<dynamic, dynamic> comparable, IComparer comparer)
        {
            IComparer<object> objectComparer = AsObjectComparer(comparer);
            if (objectComparer is TextComparerAdapter && TextElements() is { } text)
                return new TextOrdering(Enumerable.OrderBy(text, TextKey(comparable), objectComparer));

            return Derive(Enumerable.OrderBy<object, object>(this, comparable, objectComparer));
        }

        public IEnumerable<dynamic> OrderBy(Func<IGrouping<dynamic, dynamic>, dynamic> comparable)
        {
            return new DynamicArray(_inner.Cast<DynamicGrouping>().OrderBy(comparable, DynamicEnumerable.GetOrderingComparer<dynamic>(null)));
        }

        public IEnumerable<dynamic> OrderByDescending(Func<dynamic, dynamic> comparable)
        {
            return OrderByDescending(comparable, (IComparer)null);
        }

        public IOrderedEnumerable<object> OrderByDescending<TKey>(Func<object, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Derive(Enumerable.OrderByDescending(this, keySelector, DynamicEnumerable.GetOrderingComparer(comparer)));
        }

        public sealed override IOrderedEnumerable<object> OrderByDescending(Func<dynamic, dynamic> comparable, IComparer comparer)
        {
            IComparer<object> objectComparer = AsObjectComparer(comparer);
            if (objectComparer is TextComparerAdapter && TextElements() is { } text)
                return new TextOrdering(Enumerable.OrderByDescending(text, TextKey(comparable), objectComparer));

            return Derive(Enumerable.OrderByDescending<object, object>(this, comparable, objectComparer));
        }

        public IEnumerable<dynamic> OrderByDescending(Func<IGrouping<dynamic, dynamic>, dynamic> comparable)
        {
            return new DynamicArray(_inner.Cast<DynamicGrouping>().OrderByDescending(comparable, DynamicEnumerable.GetOrderingComparer<dynamic>(null)));
        }

        private protected virtual IOrderedEnumerable<object> CreateOrderedEnumerable<TKey>(Func<object, TKey> keySelector, IComparer<TKey> comparer, bool descending, int depth)
        {
            if (_inner is not DynamicArray && _inner is IOrderedEnumerable<object> orderedEnumerable)
            {
                return descending
                    ? Derive(Enumerable.ThenByDescending(orderedEnumerable, keySelector, comparer))
                    : Derive(Enumerable.ThenBy(orderedEnumerable, keySelector, comparer));
            }

            if (_inner is not DynamicArray dynamicArray)
            {
                return descending
                    ? Derive(Enumerable.OrderByDescending(_inner, keySelector, comparer))
                    : Derive(Enumerable.OrderBy(_inner, keySelector, comparer));
            }

            if (depth == 0)
            {
                throw new InvalidQueryException($"Cannot create {nameof(IOrderedEnumerable<object>)} because your query is too complex. Please rewrite your ordering query.");
            }

            return dynamicArray.CreateOrderedEnumerable(keySelector, comparer, descending, depth - 1);
        }


        public IOrderedEnumerable<object> CreateOrderedEnumerable<TKey>(Func<object, TKey> keySelector, IComparer<TKey> comparer, bool descending)
        {
            return CreateOrderedEnumerable(keySelector, DynamicEnumerable.GetOrderingComparer(comparer), descending, 32);
        }

        public IEnumerable<dynamic> ThenBy(Func<dynamic, dynamic> comparable)
        {
            return Derive(Enumerable.ThenBy(this, comparable));
        }

        public IEnumerable<dynamic> ThenBy(Func<dynamic, dynamic> comparable, IComparer<dynamic> comparer)
        {
            return Derive(Enumerable.ThenBy(this, comparable, comparer));
        }

        public IEnumerable<dynamic> ThenBy<TKey>(Func<object, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Derive(Enumerable.ThenBy(this, keySelector, comparer));
        }

        public sealed override IEnumerable<dynamic> ThenBy(Func<dynamic, dynamic> comparable, IComparer comparer)
        {
            return Derive(Enumerable.ThenBy<object, object>(this, comparable, AsObjectComparer(comparer)));
        }

        public IEnumerable<dynamic> ThenByDescending(Func<dynamic, dynamic> keySelector)
        {
            return Derive(Enumerable.ThenByDescending(this, keySelector));
        }

        public IEnumerable<dynamic> ThenByDescending(Func<dynamic, dynamic> keySelector, IComparer<dynamic> comparer)
        {
            return Derive(Enumerable.ThenByDescending(this, keySelector, comparer));
        }

        public IEnumerable<dynamic> ThenByDescending<TKey>(Func<object, TKey> keySelector, IComparer<TKey> comparer)
        {
            return Derive(Enumerable.ThenByDescending(this, keySelector, comparer));
        }

        public sealed override IEnumerable<dynamic> ThenByDescending(Func<dynamic, dynamic> keySelector, IComparer comparer)
        {
            return Derive(Enumerable.ThenByDescending<object, object>(this, keySelector, AsObjectComparer(comparer)));
        }

        public dynamic GroupBy(Func<dynamic, dynamic> keySelector)
        {
            return new DynamicArray(Enumerable.GroupBy(this, keySelector).Select(x => new DynamicGrouping(x)));
        }

        public dynamic GroupBy(Func<dynamic, dynamic> keySelector, Func<dynamic, dynamic> selector)
        {
            return new DynamicArray(Enumerable.GroupBy(this, keySelector, selector).Select(x => new DynamicGrouping(x)));
        }

        public dynamic Last()
        {
            return Enumerable.Last(this);
        }

        public dynamic LastOrDefault()
        {
            return Enumerable.LastOrDefault(this) ?? DynamicNullObject.Null;
        }

        public dynamic Last(Func<dynamic, bool> predicate)
        {
            return Enumerable.Last(this, predicate);
        }

        public dynamic LastOrDefault(Func<dynamic, bool> predicate)
        {
            return Enumerable.LastOrDefault(this, predicate) ?? DynamicNullObject.Null;
        }

        public dynamic IndexOf(dynamic item)
        {
            return IndexOf(item, -1, -1);
        }

        public dynamic IndexOf(dynamic item, int index)
        {
            return IndexOf(item, index, -1);
        }

        public dynamic IndexOf(dynamic item, int index, int count)
        {
            var items = Enumerable.ToList(this);

            if (index > -1 && count > -1)
                return IndexOfInternal(item, items, index, count);

            if (index > -1)
                return IndexOfInternal(item, items, index, -1);

            return IndexOfInternal(item, items, 0, items.Count);
        }

        private static dynamic IndexOfInternal(dynamic item, List<object> items, int index, int count)
        {
            object original = item;
            object converted = InternalConvert(original);
            if (DefaultElementRule.TryCreate(original, converted, enumerableOrigin: false, out var rule) &&
                TryGetSearchRange(items.Count, index, count, last: false, out int start, out int end))
                return FindDefault(items, in rule, start, end, last: false);

            return count == -1 ? items.IndexOf(converted, index) : items.IndexOf(converted, index, count);
        }

        public dynamic LastIndexOf(dynamic item)
        {
            return LastIndexOf(item, -1, -1);
        }

        public dynamic LastIndexOf(dynamic item, int index)
        {
            return LastIndexOf(item, index, -1);
        }

        public dynamic LastIndexOf(dynamic item, int index, int count)
        {
            var items = Enumerable.ToList(this);

            if (index > -1 && count > -1)
                return LastIndexOfInternal(item, items, index, count);

            return index > -1 ? LastIndexOfInternal(item, items, index, -1) : LastIndexOfInternal(item, items, items.Count - 1, items.Count);
        }

        private static dynamic LastIndexOfInternal(dynamic item, List<object> items, int index, int count)
        {
            object original = item;
            object converted = InternalConvert(original);
            if (DefaultElementRule.TryCreate(original, converted, enumerableOrigin: false, out var rule) &&
                TryGetSearchRange(items.Count, index, count, last: true, out int start, out int end))
                return FindDefault(items, in rule, start, end, last: true);

            return count == -1 ? items.LastIndexOf(converted, index) : items.LastIndexOf(converted, index, count);
        }

        // Invalid ranges and empty lists stay with List<T>, including its exact exceptions and LastIndexOf shortcut.
        private static bool TryGetSearchRange(int size, int index, int count, bool last, out int start, out int end)
        {
            start = end = 0;
            if (size == 0 || count < -1)
                return false;

            if (last)
            {
                if ((uint)index >= (uint)size || count > index + 1)
                    return false;

                end = index + 1;
                start = count == -1 ? 0 : end - count;
                return true;
            }

            if ((uint)index > (uint)size || count > size - index)
                return false;

            start = index;
            end = count == -1 ? size : index + count;
            return true;
        }

        private static int FindDefault(List<object> items, in DefaultElementRule rule, int start, int end, bool last)
        {
            if (last)
            {
                for (int i = end - 1; i >= start; i--)
                {
                    if (rule.Matches(items[i]))
                        return i;
                }
            }
            else
            {
                for (int i = start; i < end; i++)
                {
                    if (rule.Matches(items[i]))
                        return i;
                }
            }

            return -1;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static dynamic InternalConvert(dynamic item)
        {
            switch (item)
            {
                case int:
                case short:
                case ushort:
                case uint:
                case ulong and <= long.MaxValue:
                    return Convert.ToInt64(item);
                case float:
                    return Convert.ToDouble(item);
                case char:
                    return Convert.ToString(item);
                default:
                    return item;
            }
        }

        public IEnumerable<dynamic> Take(int count)
        {
            return Derive(Enumerable.Take(this, count));
        }

        public IEnumerable<dynamic> Skip(int count)
        {
            return Derive(Enumerable.Skip(this, count));
        }

        public IEnumerable<object> Select(Func<object, object> func)
        {
            return new DynamicArray(Enumerable.Select(this, func));
        }

        public IEnumerable<object> Select(Func<IGrouping<object, object>, object> func)
        {
            return new DynamicArray(Enumerable.Select(this, o => func((IGrouping<object, object>)o)));
        }

        public IEnumerable<object> Select(Func<object, int, object> func)
        {
            return new DynamicArray(Enumerable.Select(this, func));
        }

        public IEnumerable<object> SelectMany(Func<object, IEnumerable<object>> func)
        {
            return new DynamicArray(Enumerable.SelectMany(this, func));
        }

        public IEnumerable<object> SelectMany(Func<object, IEnumerable<object>> func, Func<object, object, object> selector)
        {
            return new DynamicArray(Enumerable.SelectMany(this, func, selector));
        }

        public IEnumerable<object> SelectMany(Func<object, int, IEnumerable<object>> func)
        {
            return new DynamicArray(Enumerable.SelectMany(this, func));
        }

        public IEnumerable<object> Where(Func<object, bool> func)
        {
            return Derive(Enumerable.Where(this, func));
        }

        public IEnumerable<object> Where(Func<object, int, bool> func)
        {
            return Derive(Enumerable.Where(this, func));
        }

        public IEnumerable<object> Distinct()
        {
            return Derive(Enumerable.Distinct(this, new DynamicArrayValueEqualityComparer(CurrentIndexingScope.Current?.IndexContext)));
        }

        public dynamic DefaultIfEmpty(object defaultValue = null)
        {
            return Enumerable.DefaultIfEmpty(this, defaultValue ?? DynamicNullObject.Null);
        }

        public IEnumerable<dynamic> Except(IEnumerable<dynamic> except)
        {
            return Derive(Enumerable.Except(this, except));
        }

        public IEnumerable<dynamic> Reverse()
        {
            return Derive(Enumerable.Reverse(this));
        }

        public bool SequenceEqual(IEnumerable<dynamic> second)
        {
            return SequencesEqual(this, second);
        }

        public bool SequenceEqual(IEnumerable second)
        {
            return SequenceEqual(second.Cast<object>());
        }

        internal static bool SequencesEqual(IEnumerable<object> first, IEnumerable<object> second)
        {
            ArgumentNullException.ThrowIfNull(first);
            ArgumentNullException.ThrowIfNull(second);

            using var firstEnumerator = first.GetEnumerator();
            using var secondEnumerator = second.GetEnumerator();
            while (firstEnumerator.MoveNext())
            {
                if (secondEnumerator.MoveNext() == false)
                    return false;

                if (EqualsBlittableValue(firstEnumerator.Current, secondEnumerator.Current) == false)
                    return false;
            }

            return secondEnumerator.MoveNext() == false;
        }

        // Raven's default scalar equality: stored and CLR text compare as text (a char matches one-character stored text), CLR null matches DynamicNullObject, other values use Equals.
        internal static bool EqualsBlittableValue(object first, object second)
        {
            return (first, second) switch
            {
                (LazyStringValue left, string right) => EqualsText(left, right),
                (string left, LazyStringValue right) => EqualsText(right, left),
                (null, _) => second is null or DynamicNullObject,
                _ => second != null && first.Equals(second) || EqualsTextOrNull(first, second)
            };
        }

        private static bool EqualsText(LazyStringValue text, string value)
        {
            // An encoded match can replace a lone surrogate with U+FFFD; decoded equality cannot.
            return text.Equals(value) && (text.HasStringValue || text.Size == value.Length || IsWellFormedUtf16(value));
        }

        private static bool IsWellFormedUtf16(string value)
        {
            for (int i = 0; i < value.Length; i++)
            {
                if (char.IsSurrogate(value[i]) == false)
                    continue;
                if (char.IsSurrogatePair(value, i) == false)
                    return false;
                i++;
            }
            return true;
        }

        private static bool EqualsTextOrNull(object first, object second)
        {
            return (first, second) switch
            {
                (first: null or DynamicNullObject, second: null or DynamicNullObject) => true,
                // LazyCompressedStringValue.Equals(object) explicitly supports CLR strings.
                // ReSharper disable once SuspiciousTypeConversion.Global
                (string left, LazyCompressedStringValue right) => right.Equals(left),
                (char left, LazyStringValue right) => EqualsCharacter(right, left),
                // ReSharper disable once SuspiciousTypeConversion.Global
                (char left, LazyCompressedStringValue right) => right.Equals(left.ToString()),
                (LazyStringValue left, char right) => EqualsCharacter(left, right),
                // ReSharper disable once SuspiciousTypeConversion.Global
                (LazyCompressedStringValue left, char right) => left.Equals(right.ToString()),
                _ => false
            };
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool EqualsCharacter(LazyStringValue text, char character)
        {
            if (text.IsDisposed)
                return text.Equals(character.ToString());

            if (text.HasStringValue)
            {
                var value = (string)text;
                return value.Length == 1 && value[0] == character;
            }

            if (char.IsAscii(character))
                return text.Size == 1 && text.AsReadOnlySpan()[0] == character;

            return EqualsCharacterUtf8(text, character);
        }

        private static bool EqualsCharacterUtf8(LazyStringValue text, char character)
        {
            Span<byte> utf8Character = stackalloc byte[Sparrow.Encodings.Utf8.GetMaxByteCount(1)];
            int byteCount = GetUtf8Character(character, utf8Character);
            return byteCount > 0 && text.Size == byteCount && utf8Character.Slice(0, byteCount).SequenceEqual(text.AsReadOnlySpan());
        }

        private static int GetUtf8Character(char character, Span<byte> destination)
        {
            // A lone surrogate has no UTF-8 form; the default encoder substitutes U+FFFD.
            return char.IsSurrogate(character) ? 0 : Sparrow.Encodings.Utf8.GetBytes(MemoryMarshal.CreateReadOnlySpan(ref character, 1), destination);
        }

        public IEnumerable<dynamic> AsEnumerable()
        {
            return this;
        }

        public dynamic[] ToArray()
        {
            return Enumerable.ToArray(this);
        }

        public List<dynamic> ToList()
        {
            return Enumerable.ToList(this);
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<IGrouping<dynamic, dynamic>, dynamic> keySelector)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, o => keySelector((IGrouping<object, object>)o)));
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<IGrouping<dynamic, dynamic>, dynamic> keySelector, IEqualityComparer<dynamic> comparer)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, o => keySelector((IGrouping<object, object>)o), comparer));
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<IGrouping<dynamic, dynamic>, dynamic> keySelector, Func<IGrouping<dynamic, dynamic>, dynamic> elementSelector)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, o => keySelector((IGrouping<object, object>)o), u => elementSelector((IGrouping<object, object>)u)));
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<IGrouping<dynamic, dynamic>, dynamic> keySelector, Func<IGrouping<dynamic, dynamic>, dynamic> elementSelector, IEqualityComparer<dynamic> comparer)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, o => keySelector((IGrouping<object, object>)o), u => elementSelector((IGrouping<object, object>)u), comparer));
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<dynamic, dynamic> keySelector)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, keySelector));
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<dynamic, dynamic> keySelector, IEqualityComparer<dynamic> comparer)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, keySelector, comparer));
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<dynamic, dynamic> keySelector, Func<dynamic, dynamic> elementSelector)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, keySelector, elementSelector));
        }

        public IDictionary<dynamic, dynamic> ToDictionary(Func<dynamic, dynamic> keySelector, Func<dynamic, dynamic> elementSelector, IEqualityComparer<dynamic> comparer)
        {
            return new DynamicDictionary(Enumerable.ToDictionary(this, keySelector, elementSelector, comparer));
        }

        public ILookup<TKey, dynamic> ToLookup<TKey>(Func<dynamic, TKey> keySelector, Func<dynamic, dynamic> elementSelector = null)
        {
            if (elementSelector == null)
                return Enumerable.ToLookup(this, keySelector);

            return Enumerable.ToLookup(this, keySelector, elementSelector);
        }

        public IEnumerable<dynamic> OfType<T>()
        {
            return Derive(Enumerable.OfType<T>(this).Cast<object>());
        }

        public IEnumerable<dynamic> Cast<T>()
        {
            return Derive(Enumerable.Cast<T>(this).Cast<object>());
        }

        public dynamic ElementAt(int index)
        {
            return Enumerable.ElementAt(this, index);
        }

        public dynamic ElementAtOrDefault(int index)
        {
            return Enumerable.ElementAtOrDefault(this, index) ?? DynamicNullObject.Null;
        }

        public long LongCount()
        {
            return Enumerable.LongCount(this);
        }

        public long LongCount(Func<dynamic, bool> predicate)
        {
            return Enumerable.LongCount(this, predicate);
        }

        public dynamic Aggregate(Func<dynamic, dynamic, dynamic> func)
        {
            return Enumerable.Aggregate(this, func);
        }

        public dynamic Aggregate(dynamic seed, Func<dynamic, dynamic, dynamic> func)
        {
            return Enumerable.Aggregate(this, (object)seed, func);
        }

        public dynamic Aggregate(dynamic seed, Func<dynamic, dynamic, dynamic> func, Func<dynamic, dynamic> resultSelector)
        {
            return Enumerable.Aggregate(this, (object)seed, func, resultSelector);
        }

        public IEnumerable<dynamic> TakeWhile(Func<dynamic, bool> predicate)
        {
            return Derive(Enumerable.TakeWhile(this, predicate));
        }

        public IEnumerable<dynamic> TakeWhile(Func<dynamic, int, bool> predicate)
        {
            return Derive(Enumerable.TakeWhile(this, predicate));
        }

        public IEnumerable<dynamic> SkipWhile(Func<dynamic, bool> predicate)
        {
            return Derive(Enumerable.SkipWhile(this, predicate));
        }

        public IEnumerable<dynamic> SkipWhile(Func<dynamic, int, bool> predicate)
        {
            return Derive(Enumerable.SkipWhile(this, predicate));
        }

        public IEnumerable<dynamic> Join(IEnumerable<dynamic> items, Func<dynamic, dynamic> outerKeySelector, Func<dynamic, dynamic> innerKeySelector,
                                            Func<dynamic, dynamic, dynamic> resultSelector)
        {
            return new DynamicArray(Enumerable.Join(this, items, outerKeySelector, innerKeySelector, resultSelector));
        }

        public IEnumerable<dynamic> GroupJoin(IEnumerable<dynamic> items, Func<dynamic, dynamic> outerKeySelector, Func<dynamic, dynamic> innerKeySelector,
                                            Func<dynamic, dynamic, dynamic> resultSelector)
        {
            return new DynamicArray(Enumerable.GroupJoin(this, items, outerKeySelector, innerKeySelector, resultSelector));
        }

        public IEnumerable<dynamic> Concat(IEnumerable second)
        {
            return Derive(Enumerable.Concat(this, second.Cast<object>()));
        }

        public IEnumerable<dynamic> Zip(IEnumerable second, Func<dynamic, dynamic, dynamic> resultSelector)
        {
            return new DynamicArray(Enumerable.Zip(this, second.Cast<object>(), resultSelector));
        }

        public IEnumerable<dynamic> Union(IEnumerable second)
        {
            return Derive(Enumerable.Union(this, second.Cast<object>()));
        }

        public IEnumerable<dynamic> Intersect(IEnumerable second)
        {
            return Derive(Enumerable.Intersect(this, second.Cast<object>(), new DynamicArrayValueEqualityComparer(CurrentIndexingScope.Current?.IndexContext)));
        }


        public struct DynamicArrayIterator<T> : IEnumerator<object>
            where T : struct, IEnumerator<object>
        {
            private T _inner;

            public DynamicArrayIterator(T inner)
            {
                _inner = inner;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool MoveNext()
            {
                bool result = false;
                if (_inner.MoveNext())
                {
                    Current = TypeConverter.ToDynamicType(_inner.Current);
                    result = true;
                }

                return result;
            }

            public void Reset()
            {
                _inner.Reset();
            }

            public object Current { get; private set; }

            object IEnumerator.Current => Current;

            public void Dispose()
            {
                _inner.Dispose();
            }
        }

        public struct DynamicArrayIterator : IEnumerator<object>
        {
            private readonly IEnumerator<object> _inner;

            public DynamicArrayIterator(IEnumerable<object> items) : this(items.GetEnumerator())
            {
            }

            internal DynamicArrayIterator(IEnumerator<object> inner)
            {
                _inner = inner;
                Current = null;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool MoveNext()
            {
                if (_inner.MoveNext() == false)
                    return false;

                Current = TypeConverter.ToDynamicType(_inner.Current);
                return true;
            }

            public void Reset()
            {
                _inner.Reset();
            }

            public object Current { get; private set; }

            object IEnumerator.Current => Current;

            public void Dispose()
            {
                _inner.Dispose();
            }
        }

        public override bool Equals(object obj)
        {
            if (ReferenceEquals(null, obj))
                return false;

            if (ReferenceEquals(this, obj))
                return true;

            if (obj is DynamicArray array)
                return Equals(_inner, array._inner);

            return Equals(_inner, obj);
        }

        public override int GetHashCode()
        {
            return _inner?.GetHashCode() ?? 0;
        }

        public sealed class DynamicGrouping : DynamicArray, IGrouping<object, object>
        {
            private readonly IGrouping<dynamic, dynamic> _grouping;

            public DynamicGrouping(IGrouping<dynamic, dynamic> grouping)
                : base(grouping)
            {
                _grouping = grouping;
            }

            public dynamic Key => _grouping.Key;

            IEnumerator IEnumerable.GetEnumerator()
            {
                return GetEnumerator();
            }
        }

        private sealed class DynamicArrayValueEqualityComparer : IEqualityComparer<object>
        {
            private readonly JsonOperationContext _context;

            public DynamicArrayValueEqualityComparer(JsonOperationContext context)
            {
                _context = context;
            }

            public new bool Equals(object x, object y)
            {
                if (ReferenceEquals(x, y))
                    return true;

                if (x is null || y is null)
                    return false;

                x = InternalConvert(x);
                y = InternalConvert(y);

                if (_context == null)
                    return EqualityComparer<object>.Default.Equals(x, y);

                if (x is string xAsString && y is string yAsString)
                    return xAsString.Equals(yAsString, StringComparison.Ordinal);

                if (x is LazyStringValue xLsv && y is string yAsString2)
                {
                    using (var yInner = _context.GetLazyString(yAsString2))
                        return xLsv.Equals(yInner);
                }

                if (x is LazyCompressedStringValue xLcsv && y is string yAsString3)
                {
                    using (var xInner = xLcsv.ToLazyStringValue())
                    using (var yInner = _context.GetLazyString(yAsString3))
                        return xInner.Equals(yInner);
                }

                if (x is string xAsString2 && y is LazyStringValue yLsv)
                {
                    using (var xInner = _context.GetLazyString(xAsString2))
                        return xInner.Equals(yLsv);
                }

                if (x is string xAsString3 && y is LazyCompressedStringValue yLcsv)
                {
                    using (var yInner = yLcsv.ToLazyStringValue())
                    using (var xInner = _context.GetLazyString(xAsString3))
                        return xInner.Equals(yInner);
                }

                return EqualityComparer<object>.Default.Equals(x, y);
            }

            public int GetHashCode(object obj)
            {
                if (_context == null || obj is not string s)
                    return EqualityComparer<object>.Default.GetHashCode(obj);

                using (var lsv = _context.GetLazyString(s))
                    return lsv.GetHashCode();
            }
        }
    }
}
