using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using JetBrains.Annotations;
using Raven.Server.Utils;
using Sparrow.Json;

namespace Raven.Server.Documents.Indexes.Static
{
    public partial class DynamicArray
    {
        private static IComparer<object> AsObjectComparer([CanBeNull] IComparer comparer)
        {
            // Null and IComparer<object> comparers use the shared generic DynamicEnumerable ordering: null or Comparer<object>.Default
            // selects Raven's default object ordering; any other object comparer receives the keys unconverted and owns the comparison.
            if (comparer is null or IComparer<object>)
                return Linq.DynamicEnumerable.GetOrderingComparer((IComparer<object>)comparer);

            if (ReferenceEquals(comparer, Comparer<char>.Default))
                return new DefaultCharacterComparerAdapter();

            if (comparer is IComparer<char>)
                return new CharacterComparerAdapter(comparer);

            if (IsTextOrderingComparer(comparer))
                return new TextComparerAdapter(comparer);

            return new NonGenericComparerAdapter(comparer);
        }

        private static bool IsTextOrderingComparer(IComparer comparer)
        {
            return comparer is StringComparer or Comparer<string> ||
                   comparer is IComparer<string> && HasComparerContract(comparer, typeof(IComparer<string>));
        }

        internal static bool IsTextEqualityComparer(IEqualityComparer comparer)
        {
            if (comparer is IEqualityComparer<object>)
                return false;

            return comparer is StringComparer or EqualityComparer<string> ||
                   comparer is IEqualityComparer<string> && HasComparerContract(comparer, typeof(IEqualityComparer<string>));
        }

        // IsAssignableFrom also accepts contravariant object/IComparable comparers; those keep value semantics.
        private static bool HasComparerContract(object comparer, Type contract) =>
            Array.IndexOf(comparer.GetType().GetInterfaces(), contract) >= 0;

        // Only owned enumeration can expose values before DynamicArray parses their text.
        private protected virtual IEnumerable<object> ConvertedSource => GetType() == typeof(DynamicArray) ? _inner : null;

        private IEnumerable<object> SourceBeforeConversion()
        {
            IEnumerable<object> source = ConvertedSource;
            if (source is DynamicArray inner)
                return inner.SourceBeforeConversion() ?? inner;

            return source;
        }

        private IEnumerable<object> TextElements()
        {
            IEnumerable<object> source = SourceBeforeConversion();
            return source == null ? null : KeepText(source);
        }

        private static IEnumerable<object> KeepText(IEnumerable<object> source)
        {
            foreach (object value in source)
                yield return TypeConverter.ToDynamicText(value);
        }

        private static Func<object, object> TextKey(Func<object, object> keySelector)
        {
            ArgumentNullException.ThrowIfNull(keySelector);
            return text =>
            {
                object element = TypeConverter.ToDynamicType(text);
                object key = keySelector(element);
                return ReferenceEquals(key, element) ? text : key;
            };
        }

        internal static bool ContainsText(IEnumerable<object> source, object item, IEqualityComparer comparer, bool convertElements = false)
        {
            object text = ConvertTextComparerValue(item);
            object unavailable = null;
            foreach (object value in source)
            {
                // Text is only borrowed for this comparison; do not retain a decompressed buffer.
                object element = convertElements && value is not (string or LazyStringValue or LazyCompressedStringValue)
                    ? TypeConverter.ToDynamicType(value) : value;
                if (TryConvertTextComparerValue(element, out object converted) == false)
                {
                    unavailable ??= element;
                    continue;
                }

                if (comparer.Equals(converted, text))
                    return true;
            }

            // A later match decides Contains even if an earlier element's text was lost.
            if (unavailable != null)
                ConvertTextComparerValue(unavailable);

            return false;
        }

        private static object ConvertTextComparerValue(object value)
        {
            if (TryConvertTextComparerValue(value, out object converted))
                return converted;

            throw new InvalidCastException($"Cannot pass a {value.GetType().Name} to a string comparer because its original text is not available.");
        }

        private static bool TryConvertTextComparerValue(object value, out object converted)
        {
            converted = value;
            switch (value)
            {
                case null or string:
                    return true;
                case LazyStringValue or LazyCompressedStringValue:
                    converted = value.ToString();
                    return true;
                case DynamicNullObject:
                    converted = null;
                    return true;
                case DateTime or DateTimeOffset or TimeSpan or DateOnly or TimeOnly:
                    return false;
                default:
                    return true;
            }
        }

        private sealed class TextComparerAdapter : IComparer<object>
        {
            private readonly IComparer _comparer;

            public TextComparerAdapter(IComparer comparer)
            {
                _comparer = comparer;
            }

            public int Compare(object x, object y) =>
                _comparer.Compare(ConvertTextComparerValue(x), ConvertTextComparerValue(y));
        }

        // Keep lexical elements for subsequent comparers; normal enumeration still returns dynamic values.
        private sealed class TextOrdering : DynamicArray
        {
            private readonly IOrderedEnumerable<object> _ordered;

            public TextOrdering(IOrderedEnumerable<object> ordered) : base(ordered)
            {
                _ordered = ordered;
            }

            private protected override IEnumerable<object> ConvertedSource => _ordered;

            private protected override IOrderedEnumerable<object> CreateOrderedEnumerable<TKey>(Func<object, TKey> keySelector,
                IComparer<TKey> comparer, bool descending, int depth)
            {
                ArgumentNullException.ThrowIfNull(keySelector);
                Func<object, TKey> key = typeof(TKey) == typeof(object) && comparer is TextComparerAdapter
                    ? (Func<object, TKey>)(object)TextKey((Func<object, object>)(object)keySelector)
                    : text => keySelector(TypeConverter.ToDynamicType(text));
                return new TextOrdering(_ordered.CreateOrderedEnumerable(key, comparer, descending));
            }
        }

        private sealed class DefaultCharacterComparerAdapter : IComparer<object>
        {
            public int Compare(object x, object y)
            {
                var leftIsText = x is LazyStringValue or LazyCompressedStringValue;
                var leftText = leftIsText ? x.ToString() : null;
                var leftIsCharacter = leftIsText && leftText.Length == 1;
                var leftCharacter = leftIsCharacter ? leftText[0] : default;

                var rightIsText = y is LazyStringValue or LazyCompressedStringValue;
                var rightText = rightIsText ? y.ToString() : null;
                var rightIsCharacter = rightIsText && rightText.Length == 1;
                var rightCharacter = rightIsCharacter ? rightText[0] : default;

                if ((leftIsCharacter || x is char) && (rightIsCharacter || y is char))
                    return Comparer<char>.Default.Compare(leftIsCharacter ? leftCharacter : (char)x,
                        rightIsCharacter ? rightCharacter : (char)y);

                object left;
                if (leftIsText)
                    left = leftIsCharacter ? leftCharacter : leftText;
                else
                    left = x is DynamicNullObject ? null : x;

                object right;
                if (rightIsText)
                    right = rightIsCharacter ? rightCharacter : rightText;
                else
                    right = y is DynamicNullObject ? null : y;

                return ((IComparer)Comparer<char>.Default).Compare(left, right);
            }
        }

        private sealed class CharacterComparerAdapter : IComparer<object>
        {
            private readonly IComparer _comparer;

            public CharacterComparerAdapter(IComparer comparer)
            {
                _comparer = comparer;
            }

            public int Compare(object x, object y)
            {
                return _comparer.Compare(ConvertComparerValue(x, isCompareCharacters: true), ConvertComparerValue(y, isCompareCharacters: true));
            }
        }

        private sealed class NonGenericComparerAdapter : IComparer<object>
        {
            private readonly IComparer _comparer;

            public NonGenericComparerAdapter(IComparer comparer)
            {
                _comparer = comparer;
            }

            public int Compare(object x, object y)
            {
                return _comparer.Compare(ConvertComparerValue(x), ConvertComparerValue(y));
            }
        }

        internal static object ConvertComparerValue(object value, bool isCompareCharacters = false)
        {
            if (value is LazyStringValue or LazyCompressedStringValue)
            {
                var text = value.ToString();
                return isCompareCharacters && text.Length == 1
                    ? text[0]
                    : text;
            }

            return value switch
            {
                DynamicNullObject => null,
                _ => value
            };
        }
    }
}
