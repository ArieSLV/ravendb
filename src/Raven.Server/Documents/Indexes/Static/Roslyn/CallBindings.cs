using System;
using System.Collections.Generic;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.FindSymbols;
using Microsoft.CodeAnalysis.Operations;
using static Raven.Server.Documents.Indexes.Static.Roslyn.Rewriters.RavenLinqOptimizer;

namespace Raven.Server.Documents.Indexes.Static.Roslyn
{
    // Object views, call-local forwarding and target verification use C#/DLR overload selection.
    // AdditionalSources trees remain read-only.
    internal sealed class CallBindings
    {
        private readonly Dictionary<SyntaxNode, Func<SyntaxNode, SyntaxNode>> _rewrites = new();
        private readonly List<MemberDeclarationSyntax> _forwarders = new();
        private readonly SemanticModel _model;
        private readonly HashSet<ExpressionSyntax> _producers;
        private readonly Func<ExpressionSyntax, ITypeSymbol> _lowered;
        private readonly Func<ExpressionSyntax, TypeInfo> _loweredValue;
        private readonly HashSet<ISymbol> _settledVisiting = new(SymbolEqualityComparer.Default);
        private readonly HashSet<string> _identifiers;
        private readonly Dictionary<ISymbol, ExpressionSyntax> _locals = new(SymbolEqualityComparer.Default);
        private readonly HashSet<ISymbol> _visiting = new(SymbolEqualityComparer.Default);
        private readonly string _helper;
        private readonly INamedTypeSymbol _helperType, _linqType;
        private readonly string _frameworkPrefix;
        private readonly HashSet<IAssemblySymbol> _frameworkAssemblies;
        private readonly INamedTypeSymbol _equalityComparer, _objectComparer;
        private readonly INamedTypeSymbol _objectSequence;
        private int _site;
        internal IEnumerable<SyntaxNode> Nodes => _rewrites.Keys;
        private static readonly SymbolDisplayFormat Types = SymbolDisplayFormat.FullyQualifiedFormat;
        internal static bool ObjectElement(ITypeSymbol type) => type != null &&
            (type.SpecialType == SpecialType.System_Object || type.TypeKind == TypeKind.Dynamic);
        // Failed calls keep their CLR diagnostic when the written element contracts settle the call
        // or every candidate requires a sequence at a position whose argument can never supply one.
        internal static bool WrittenClrMismatch(SemanticModel model, InvocationExpressionSyntax call)
        {
            var target = model.GetSymbolInfo(call);
            if (target.CandidateReason != CandidateReason.OverloadResolutionFailure)
                return false;

            var arguments = call.ArgumentList.Arguments;
            return WrittenClrMismatch(model, target.CandidateSymbols.OfType<IMethodSymbol>().Select(method => method.OriginalDefinition),
                arguments, arguments.Select(argument => argument.Expression).ToList());
        }

        // The shape supplies positions only; semantic operands are the original receiver and argument nodes.
        private static bool WrittenClrMismatch(SemanticModel model, IEnumerable<IMethodSymbol> candidates,
            SeparatedSyntaxList<ArgumentSyntax> shape, IReadOnlyList<ExpressionSyntax> operands)
        {
            var applicable = candidates.Where(method => Accepts(method, shape)).ToList();
            if (applicable.Count == 0)
                return false;

            var types = operands.Select(operand => model.GetTypeInfo(operand).Type).ToArray();
            var positions = Enumerable.Range(0, types.Length);
            ITypeSymbol Parameter(IMethodSymbol method, int i) => method.Parameters[ParameterIndex(method, shape, i)].Type;

            return applicable.Any(method => positions.All(i => Typed(types[i], Parameter(method, i)))) ||
                   applicable.All(method => positions.Any(i => Sequence(Parameter(method, i)) && CannotSupplySequence(model.Compilation, types[i])));
        }

        private static bool CannotSupplySequence(Compilation compilation, ITypeSymbol type) =>
            type is { TypeKind: not (TypeKind.Dynamic or TypeKind.Error) } &&
            compilation.ClassifyConversion(type, compilation.GetSpecialType(SpecialType.System_Collections_IEnumerable)).Exists == false &&
            compilation.GetTypesByMetadataName(typeof(System.Dynamic.IDynamicMetaObjectProvider).FullName)
                .All(provider => compilation.ClassifyConversion(type, provider).Exists == false);

        private static bool Typed(ITypeSymbol argument, ITypeSymbol parameter) =>
            argument == null ? Sequence(parameter) == false :
            argument.TypeKind is not (TypeKind.Dynamic or TypeKind.Error) &&
            (parameter is ITypeParameterSymbol ||
             parameter is INamedTypeSymbol { IsGenericType: true } shape && argument.AllInterfaces.Prepend(argument).OfType<INamedTypeSymbol>()
                 .Where(type => SymbolEqualityComparer.Default.Equals(type.OriginalDefinition, shape.OriginalDefinition)).ToList() is { Count: > 0 } views &&
                 (shape.OriginalDefinition.SpecialType != SpecialType.System_Collections_Generic_IEnumerable_T ||
                  views.All(type => ObjectElement(type.TypeArguments[0]) == false)));

        private static bool ObjectsType(ITypeSymbol type) => GeneratedSourceSelector.IsObjects(type);
        // Write a dynamic formal as object to keep a contextual call statically bound.
        private static TypeSyntax Formal(ITypeSymbol type) => type.TypeKind == TypeKind.Dynamic
            ? SyntaxFactory.PredefinedType(SyntaxFactory.Token(SyntaxKind.ObjectKeyword)) : SyntaxFactory.ParseTypeName(type.ToDisplayString(Types));
        private static bool Sequence(ITypeSymbol type) => type is INamedTypeSymbol
            { OriginalDefinition.SpecialType: SpecialType.System_Collections_Generic_IEnumerable_T };
        private static ITypeSymbol ElementContract(IParameterSymbol p) => p.IsParams && p.Type is IArrayTypeSymbol a ? a.ElementType : p.Type;
        private static IEnumerable<IArgumentOperation> BoundArguments(IOperation operation) => operation switch
        {
            IInvocationOperation invocation => invocation.Arguments,
            IObjectCreationOperation creation => creation.Arguments,
            IPropertyReferenceOperation property => property.Arguments,
            _ => Array.Empty<IArgumentOperation>()
        };
        // The bound call distinguishes a params array from one collected element.
        private ITypeSymbol ArgumentContract(SyntaxNode call, IParameterSymbol parameter, ArgumentSyntax argument) =>
            parameter.IsParams && BoundArguments(_model.GetOperation(call)).Any(a => a.ArgumentKind == ArgumentKind.Explicit && a.Syntax == argument)
                ? parameter.Type : ElementContract(parameter);
        private static bool IsValueArgument(ArgumentSyntax argument) => argument.RefKindKeyword.IsKind(SyntaxKind.None);
        private ExpressionSyntax View(ExpressionSyntax e) => GeneratedSourceSelector.Objects(e, _helper);
        private ExpressionSyntax AtSequenceConversion(ExpressionSyntax original, ExpressionSyntax rewritten)
        {
            var type = original.GetAnnotations(GeneratedSourceSelector.SequenceOperandBinding).SingleOrDefault()?.Data switch
            {
                "dynamic" => _model.Compilation.DynamicType,
                "object" => _model.Compilation.ObjectType,
                _ => _model.GetTypeInfo(original).Type
            };
            if (ObjectElement(type) == false)
                return View(rewritten);

            var prepared = GeneratedSourceSelector.Adapt(rewritten, _helper, nameof(Linq.DynamicEnumerable.PrepareSequenceConversion));
            // Keep the original static object cast or let C# apply the contextual dynamic conversion in the index.
            return type.TypeKind == TypeKind.Dynamic ? prepared :
                SyntaxFactory.CastExpression(SyntaxFactory.PredefinedType(SyntaxFactory.Token(SyntaxKind.ObjectKeyword)), prepared);
        }
        private ExpressionSyntax Iterate(ExpressionSyntax source) => GeneratedSourceSelector.Adapt(source, _helper, nameof(Linq.DynamicEnumerable.EnumerateObjects));
        internal CallBindings(SyntaxNode root, SemanticModel model, HashSet<ExpressionSyntax> producers, string helper, INamedTypeSymbol helperType, INamedTypeSymbol linqType, Func<ExpressionSyntax, ITypeSymbol> lowered, Func<ExpressionSyntax, TypeInfo> loweredValue, IEnumerable<SyntaxTree> additional)
        {
            _model = model;
            _producers = producers;
            _helper = helper;
            _helperType = helperType;
            _linqType = linqType;
            _lowered = lowered;
            _loweredValue = loweredValue;
            _objectSequence = model.Compilation.GetSpecialType(SpecialType.System_Collections_Generic_IEnumerable_T).Construct(model.Compilation.ObjectType);
            // The helper alias also names the framework references, so index sources cannot capture framework types of generated code.
            _frameworkPrefix = GeneratedSourceSelector.FrameworkPrefix(helper);
            var core = model.Compilation.ObjectType.ContainingAssembly;
            _frameworkAssemblies = new HashSet<IAssemblySymbol>(new[] { core, linqType.ContainingAssembly, helperType.ContainingAssembly }, SymbolEqualityComparer.Default);
            _equalityComparer = core.GetTypeByMetadataName("System.Collections.Generic.IEqualityComparer`1");
            _objectComparer = _equalityComparer.Construct(model.Compilation.ObjectType);
            _identifiers = root.DescendantTokens().Concat(additional.SelectMany(t => t.GetRoot().DescendantTokens()))
                .Where(t => t.IsKind(SyntaxKind.IdentifierToken)).Select(t => t.ValueText).ToHashSet();
            foreach (var local in root.DescendantNodes().OfType<VariableDeclaratorSyntax>().Where(v => v.Initializer != null))
                if (model.GetDeclaredSymbol(local) is { } symbol)
                {
                    _locals[symbol] = local.Initializer.Value;
                }
            foreach (var let in root.DescendantNodes().OfType<LetClauseSyntax>())
                if (model.GetDeclaredSymbol(let) is { } symbol) _locals[symbol] = let.Expression;
            // Only whole-input pattern designations are aliases; subpattern and out designations are not.
            foreach (var designation in root.DescendantNodes().OfType<SingleVariableDesignationSyntax>())
            {
                if (designation.Parent is not (DeclarationPatternSyntax or VarPatternSyntax or RecursivePatternSyntax or ListPatternSyntax))
                    continue;

                SyntaxNode pattern = designation.Parent;
                while (pattern.Parent is ParenthesizedPatternSyntax or BinaryPatternSyntax)
                    pattern = pattern.Parent;

                ExpressionSyntax input = pattern.Parent switch
                {
                    IsPatternExpressionSyntax match => match.Expression,
                    SwitchExpressionArmSyntax { Parent: SwitchExpressionSyntax expression } => expression.GoverningExpression,
                    CasePatternSwitchLabelSyntax { Parent.Parent: SwitchStatementSyntax statement } => statement.Expression,
                    _ => null
                };
                if (input != null && model.GetDeclaredSymbol(designation) is { } symbol)
                {
                    _locals[symbol] = input;
                }
            }
            // A mutable or escaped local is not a proven alias for its initializer.
            foreach (var name in root.DescendantNodes().OfType<IdentifierNameSyntax>())
                if (model.GetOperation(name) is ILocalReferenceOperation local && IsWrittenOrEscaped(local)) _locals.Remove(local.Local);
            foreach (var call in root.DescendantNodes().OfType<InvocationExpressionSyntax>()) CaptureCall(call);
            foreach (var creation in root.DescendantNodes().OfType<BaseObjectCreationExpressionSyntax>()) CaptureConstruction(creation);
            foreach (var cast in root.DescendantNodes().OfType<CastExpressionSyntax>())
            {
                if (Origin(cast.Expression) == false) continue;
                var target = model.GetTypeInfo(cast.Type).Type;
                if (ObjectsType(target))
                {
                    bool querySource = cast.HasAnnotations(GeneratedSourceSelector.GeneratedQuerySource);
                    _rewrites[cast] = n =>
                    {
                        var visited = (CastExpressionSyntax)n;
                        return visited.WithExpression(querySource ? Iterate(visited.Expression) : AtSequenceConversion(cast.Expression, visited.Expression));
                    };
                }
            }
            foreach (var from in root.DescendantNodes().OfType<FromClauseSyntax>())
                if (Origin(from.Expression) && _loweredValue(from.Expression).Type is var native && (NeedsObjects(native) || ObjectsType(native)) &&
                    PreservesNativeElementType(model.GetTypeInfo(from.Expression).Type, native) == false)
                {
                    _rewrites[from] = n => ((FromClauseSyntax)n).WithExpression(Iterate(((FromClauseSyntax)n).Expression));
                }
            // A value gets an object view where the lowered program converts it to an object-sequence slot.
            // Inferred slots follow the native value; authored functions retain the delegate they are converted to.
            var sinks = new Dictionary<SyntaxNode, List<int>>();
            foreach (var value in root.DescendantNodes().OfType<ExpressionSyntax>())
            {
                if (value.Parent is ParenthesizedExpressionSyntax || value.Parent is ArgumentSyntax argument && IsValueArgument(argument) == false ||
                    _rewrites.ContainsKey(value.Parent) || Origin(value) == false) continue;
                var valueFacts = _loweredValue(value);
                var slot = ReturnedByAnonymousFunction(value) ? model.GetTypeInfo(value).ConvertedType : valueFacts.ConvertedType;
                if (valueFacts.Type == null || ObjectsType(slot) == false || NeedsObjects(valueFacts.Type) == false) continue;
                if (sinks.TryGetValue(value.Parent, out var children) == false) sinks.Add(value.Parent, children = new List<int>());
                children.Add(value.Parent.ChildNodes().TakeWhile(child => child != value).Count());
            }
            foreach (var (parent, children) in sinks)
                _rewrites[parent] = n =>
                {
                    var originals = children.ToDictionary(i => n.ChildNodes().ElementAt(i), i => (ExpressionSyntax)parent.ChildNodes().ElementAt(i));
                    return n.ReplaceNodes(originals.Keys, (child, visited) => AtSequenceConversion(originals[child], (ExpressionSyntax)visited));
                };
            foreach (var (call, preserve) in CallerArguments(model, _rewrites.Keys.Concat<SyntaxNode>(producers).ToArray(), helper))
            {
                _rewrites.TryGetValue(call, out var inner);
                _rewrites[call] = n => inner == null ? preserve(n) : inner(preserve(n));
            }
        }
        // Preserve a native sequence element when both binding compilations agree on its type.
        private bool PreservesNativeElementType(ITypeSymbol original, ITypeSymbol lowered)
        {
            static ITypeSymbol Element(ITypeSymbol source) => source is { TypeKind: not (TypeKind.Dynamic or TypeKind.Error) } &&
                source.AllInterfaces.Prepend(source).OfType<INamedTypeSymbol>().Where(Sequence)
                    .Select(view => view.TypeArguments[0]).Distinct<ITypeSymbol>(SymbolEqualityComparer.Default).ToList() is [var element] &&
                ObjectElement(element) == false ? element : null;

            if (Element(original) is not { } before || Element(lowered) is not { } after)
                return false;
            if (SymbolEqualityComparer.Default.Equals(before, after))
                return true;

            // Both compilations share the index assembly name and AdditionalSources, including generic argument definitions.
            return SymbolFinder.FindSimilarSymbols(after, _model.Compilation).Take(2).ToArray() is [var match] &&
                   SymbolEqualityComparer.Default.Equals(match, before);
        }
        private static bool IsWrittenOrEscaped(ILocalReferenceOperation local)
        {
            IOperation value = local;
            while (value.Parent is ITupleOperation or IConversionOperation or IParenthesizedOperation or IDeclarationExpressionOperation) value = value.Parent;
            return value.Parent is IAssignmentOperation assignment && assignment.Target == value ||
                value.Parent is IIncrementOrDecrementOperation ||
                value.Parent is IArgumentOperation argument && argument.Parameter?.RefKind is RefKind.Ref or RefKind.Out ||
                local.Syntax.Ancestors().TakeWhile(n => n is not StatementSyntax).Any(n => n is RefExpressionSyntax);
        }
        // A settled value reaches its use only through lowered producers, neutral casts, conditionals and proven aliases.
        private bool Settled(ExpressionSyntax expression)
        {
            if (_producers.Contains(expression) || _producers.Contains(StripExpressionParenthesis(expression))) return true;
            if (StripExpressionParenthesis(expression) is CastExpressionSyntax neutral && ObjectElement(_model.GetTypeInfo(neutral.Type).Type)) return Settled(neutral.Expression);
            expression = StripExpressionParenthesis(expression);
            if (expression is ConditionalExpressionSyntax conditional) return Settled(conditional.WhenTrue) && Settled(conditional.WhenFalse);
            if (expression is not IdentifierNameSyntax id || _model.GetSymbolInfo(id).Symbol is not { } symbol ||
                _locals.TryGetValue(symbol, out var value) == false || _settledVisiting.Add(symbol) == false) return false;
            bool answer = Settled(value);
            _settledVisiting.Remove(symbol);
            return answer;
        }
        // Only failed shared-element inference asks for object-boundary provenance; other consumers retain their existing origin rules.
        private bool Origin(ExpressionSyntax expression, bool boundary = false)
        {
            if (_producers.Contains(expression)) return true;
            expression = StripExpressionParenthesis(expression);
            if (_producers.Contains(expression)) return true;
            switch (expression)
            {
                case IdentifierNameSyntax id when _model.GetSymbolInfo(id).Symbol is { } symbol && _locals.TryGetValue(symbol, out var value):
                    if (_visiting.Add(symbol) == false) return false;
                    bool answer = Origin(value, boundary);
                    _visiting.Remove(symbol);
                    return answer;
                // Anonymous types share their symbols by shape: follow this receiver's immutable initializer.
                case MemberAccessExpressionSyntax { Expression: IdentifierNameSyntax receiver } anonymous when boundary &&
                    _model.GetSymbolInfo(anonymous).Symbol is IPropertySymbol { ContainingType.IsAnonymousType: true } property &&
                    _model.GetSymbolInfo(receiver).Symbol is { } owner && _locals.TryGetValue(owner, out var created) &&
                    StripExpressionParenthesis(created) is AnonymousObjectCreationExpressionSyntax creation:
                    if (_visiting.Add(owner) == false) return false;
                    bool initialized = creation.Initializers.FirstOrDefault(d => SymbolEqualityComparer.Default.Equals(_model.GetDeclaredSymbol(d), property)) is { } declarator &&
                        Origin(declarator.Expression, boundary);
                    _visiting.Remove(owner); return initialized;
                case CastExpressionSyntax cast: return Origin(cast.Expression, boundary);
                case ConditionalExpressionSyntax conditional: return Origin(conditional.WhenTrue, boundary) || Origin(conditional.WhenFalse, boundary);
                case InvocationExpressionSyntax call:
                    if (Sequence(_model.GetTypeInfo(call).Type) && _model.GetSymbolInfo(call).Symbol is IMethodSymbol target &&
                        (SymbolEqualityComparer.Default.Equals(target.ContainingType, _linqType) || SymbolEqualityComparer.Default.Equals(target.ContainingType, _helperType)))
                        return boundary && Boundary(call, target) || call.ArgumentList.Arguments.Any(a => Origin(a.Expression, boundary)) ||
                            call.Expression is MemberAccessExpressionSyntax member && target is { ReducedFrom: not null } && Origin(member.Expression, boundary);
                    return false;
                default: return false;
            }
        }
        private static int ParameterIndex(IMethodSymbol method, SeparatedSyntaxList<ArgumentSyntax> args, int i)
        {
            if (args[i].NameColon != null)
                return method.Parameters.IndexOf(method.Parameters.FirstOrDefault(p => p.Name == args[i].NameColon.Name.Identifier.ValueText));
            return i < method.Parameters.Length ? i : method.Parameters.LastOrDefault()?.IsParams == true ? method.Parameters.Length - 1 : -1;
        }
        // Applicability by shape: each written argument has a parameter, each required parameter has an argument.
        private static bool Accepts(IMethodSymbol method, SeparatedSyntaxList<ArgumentSyntax> args)
        {
            var supplied = Enumerable.Range(0, args.Count).Select(i => ParameterIndex(method, args, i)).ToHashSet();
            return supplied.Contains(-1) == false && method.Parameters.All(p => p.IsOptional || p.IsParams || supplied.Contains(p.Ordinal));
        }
        // Fallback shape of one overload: the method its body calls, parameters passed as object sequences and comparers passed as object.
        private sealed record Bridge(IMethodSymbol Target, HashSet<int> Sequences, HashSet<int> Comparers);
        private static bool Open(IMethodSymbol method) => SymbolEqualityComparer.Default.Equals(method, method.ConstructedFrom);
        private static bool Mentions(ITypeSymbol type, ITypeParameterSymbol parameter) => SymbolEqualityComparer.Default.Equals(type, parameter) ||
            type is IArrayTypeSymbol array && Mentions(array.ElementType, parameter) || type is INamedTypeSymbol named && named.TypeArguments.Any(argument => Mentions(argument, parameter));
        // A System.Linq overload whose one type parameter T is the element of its IEnumerable<T> result and reaches two or more supplied inputs,
        // each an IEnumerable<T>, a T or an IEqualityComparer<T>. Its fallback is the same overload constructed with T = object.
        private Bridge SharedElement(IMethodSymbol method, SeparatedSyntaxList<ArgumentSyntax> shape)
        {
            if (method.TypeParameters is not [var element] || Accepts(method, shape) == false || method.ReturnType is not INamedTypeSymbol
                { OriginalDefinition.SpecialType: SpecialType.System_Collections_Generic_IEnumerable_T, TypeArguments: [var result] } ||
                SymbolEqualityComparer.Default.Equals(result, element) == false) return null;
            var supplied = Enumerable.Range(0, shape.Count).Select(i => ParameterIndex(method, shape, i)).ToHashSet();
            var bridge = new Bridge(method.Construct(_model.Compilation.ObjectType), new HashSet<int>(), new HashSet<int>());
            int inputs = 0;
            foreach (var p in method.Parameters.Where(p => Mentions(p.Type, element)))
            {
                if (p.IsParams || p.RefKind != RefKind.None) return null;
                if (Sequence(p.Type) && SymbolEqualityComparer.Default.Equals(((INamedTypeSymbol)p.Type).TypeArguments[0], element)) bridge.Sequences.Add(p.Ordinal);
                else if (p.Type is INamedTypeSymbol { TypeArguments: [var compared] } comparer && SymbolEqualityComparer.Default.Equals(comparer.OriginalDefinition, _equalityComparer) &&
                    SymbolEqualityComparer.Default.Equals(compared, element)) bridge.Comparers.Add(p.Ordinal);
                else if (SymbolEqualityComparer.Default.Equals(p.Type, element) == false) return null;
                if (supplied.Contains(p.Ordinal)) inputs++;
            }
            return inputs >= 2 ? bridge : null;
        }
        // The fallback casts its comparer to IEqualityComparer<object>. Preserve a typed comparer's element contract;
        // null and opaque values keep their runtime conversion when C# allows it.
        private bool ObjectComparer(ExpressionSyntax comparer)
        {
            if (_model.GetConstantValue(comparer) is { HasValue: true, Value: null } ||
                _model.GetTypeInfo(comparer).Type is not { TypeKind: not (TypeKind.Dynamic or TypeKind.Error) } type)
                return true;
            var conversion = _model.Compilation.ClassifyCommonConversion(type, _objectComparer);
            return conversion.IsImplicit || conversion.Exists &&
                (type.SpecialType == SpecialType.System_Object || type.TypeKind == TypeKind.Interface &&
                    type.AllInterfaces.Prepend(type).Any(view => SymbolEqualityComparer.Default.Equals(view.OriginalDefinition, _equalityComparer)) == false);
        }
        // Static and extension calls of System.Linq share one forwarding point; the receiver of an extension call is the first written argument.
        private bool CaptureSharedElement(InvocationExpressionSyntax call, IMethodSymbol method)
        {
            if (call.Expression is not MemberAccessExpressionSyntax access || access.Name is GenericNameSyntax || CallbackTypes(call.ArgumentList.Arguments).Count != 0) return false;
            var written = call.ArgumentList.Arguments;
            // Inapplicable non-LINQ members cannot participate; retain the complete System.Linq native group.
            var group = _model.GetMemberGroup(access).OfType<IMethodSymbol>()
                .Where(m => SymbolEqualityComparer.Default.Equals(m.ContainingType, _linqType) || Accepts(m, written))
                .Select(m => (m.ReducedFrom ?? m).OriginalDefinition)
                .Distinct<IMethodSymbol>(SymbolEqualityComparer.Default).ToList();
            if (group.Count == 0 || group.Any(m => SymbolEqualityComparer.Default.Equals(m.ContainingType, _linqType) == false) ||
                method != null && SymbolEqualityComparer.Default.Equals((method.ReducedFrom ?? method).ContainingType, _linqType) == false) return false;
            bool extension = SymbolEqualityComparer.Default.Equals(_model.GetSymbolInfo(access.Expression).Symbol, _linqType) == false;
            // Shape only (positions and names); semantic facts are read from the original receiver and argument nodes.
            var shape = extension ? written.Insert(0, SyntaxFactory.Argument(SyntaxFactory.IdentifierName("receiver"))) : written;
            var operands = (extension ? new[] { access.Expression } : Array.Empty<ExpressionSyntax>()).Concat(written.Select(argument => argument.Expression)).ToList();
            // A supplied comparer must also serve the T = object fallback.
            var bridges = group.ToDictionary(m => m, m => SharedElement(m, shape) is { } bridge && Enumerable.Range(0, shape.Count)
                .All(i => bridge.Comparers.Contains(ParameterIndex(m, shape, i)) == false || ObjectComparer(operands[i])) ? bridge : null, SymbolEqualityComparer.Default);
            if (bridges.Values.All(bridge => bridge == null)) return false;
            // A written CLR mismatch keeps its compiler error; failed inference needs an actual adaptation origin or type change.
            bool failed = _model.GetSymbolInfo(call).CandidateReason == CandidateReason.OverloadResolutionFailure;
            if (failed && WrittenClrMismatch(_model, group, shape, operands)) return false;
            if (operands.Any(o => Origin(o) || _lowered(o)?.TypeKind == TypeKind.Dynamic || failed && (Retyped(o) || Origin(o, boundary: true))) == false) return false;
            string site = Forward(group, access, constructor: false, columns: m => bridges[m],
                fallbackContract: method?.ReducedFrom != null ? method.GetConstructedReducedFrom() : method, written: shape,
                dynamicResult: _model.GetTypeInfo(call).Type?.TypeKind == TypeKind.Dynamic,
                discardedResult: _model.GetOperation(call)?.Parent is IExpressionStatementOperation);
            if (site == null) return false;
            _rewrites[call] = n =>
            {
                var c = (InvocationExpressionSyntax)n;
                var arguments = c.ArgumentList.Arguments;
                if (extension) arguments = arguments.Insert(0, SyntaxFactory.Argument(((MemberAccessExpressionSyntax)c.Expression).Expression));
                return c.WithExpression(SyntaxFactory.ParseExpression(site)).WithArgumentList(c.ArgumentList.WithArguments(arguments));
            };
            return true;
        }
        private bool Retyped(ExpressionSyntax operand) =>
            _lowered(operand) is { TypeKind: not TypeKind.Error } lowered && _model.GetTypeInfo(operand).Type is { TypeKind: not TypeKind.Error } original &&
            lowered.ToDisplayString(Types) != original.ToDisplayString(Types);

        // Only the compiler-qualified object view establishes this additional adaptation origin.
        private bool Boundary(InvocationExpressionSyntax call, IMethodSymbol target) => target.Name == nameof(Linq.DynamicEnumerable.BoundaryObjects) &&
            SymbolEqualityComparer.Default.Equals(target.ContainingType, _helperType) &&
            call.Expression is MemberAccessExpressionSyntax access && access.Expression.ToString() == _helper;

        private string Render(ITypeSymbol type, IReadOnlyDictionary<ITypeParameterSymbol, string> names = null)
        {
            var parts = type.ToDisplayParts(Types);
            return string.Concat(parts.Select((part, i) => part.Symbol is ITypeParameterSymbol parameter && names != null
                ? ParameterName(parameter, names)
                : part.Kind == SymbolDisplayPartKind.Keyword && part.ToString() == "global" &&
                parts.Skip(i).FirstOrDefault(next => next.Symbol is INamedTypeSymbol).Symbol?.ContainingAssembly is { } assembly && _frameworkAssemblies.Contains(assembly)
                    ? _frameworkPrefix[..^2] : part.ToString()));
        }
        // Roslyn symbol names are value text; generated C# must escape reserved keywords.
        private static string Identifier(string name) => SyntaxFacts.GetKeywordKind(name) == SyntaxKind.None ? name : "@" + name;
        private static string ParameterName(ITypeParameterSymbol parameter, IReadOnlyDictionary<ITypeParameterSymbol, string> names) =>
            names != null && names.TryGetValue(parameter.OriginalDefinition, out string name) ? name : Identifier(parameter.Name);
        private static string TypeParameterList(IEnumerable<ITypeParameterSymbol> parameters, IReadOnlyDictionary<ITypeParameterSymbol, string> names = null) =>
            parameters.Any() ? "<" + string.Join(",", parameters.Select(p => ParameterName(p, names))) + ">" : "";

        private HashSet<int> ObjectElementSources(InvocationExpressionSyntax call, IMethodSymbol method)
        {
            if (call.Expression is not MemberAccessExpressionSyntax access ||
                SymbolEqualityComparer.Default.Equals(_model.GetSymbolInfo(access.Expression).Symbol, _linqType) == false) return null;
            var written = access.Name is GenericNameSyntax generic ? generic.TypeArgumentList.Arguments.Select(t => _model.GetTypeInfo(t).Type).ToArray() : null;
            var args = call.ArgumentList.Arguments;
            var callbacks = args.Select(a => CallbackInvoke(a.Expression, method != null)).ToArray();
            if (callbacks.All(c => c == null)) return null;
            var candidates = method != null ? new List<IMethodSymbol> { method.OriginalDefinition } :
                _model.GetMemberGroup(access).OfType<IMethodSymbol>().Select(m => m.OriginalDefinition).Distinct<IMethodSymbol>(SymbolEqualityComparer.Default).ToList();
            HashSet<int> agreed = null;
            foreach (var m in candidates.Where(m => Accepts(m, args) && (written == null || m.Arity == written.Length)))
            {
                var objects = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default); var typed = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
                var authored = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
                if (written != null) typed.UnionWith(m.TypeParameters.Where((parameter, k) => ObjectElement(written[k]) == false));
                bool convertible = true;
                for (int i = 0; i < args.Count && convertible; i++)
                {
                    if (callbacks[i] == null) continue;
                    // An explicit delegate never converts to a non-delegate parameter or to a delegate of another arity.
                    var formal = (m.Parameters[ParameterIndex(m, args, i)].Type as INamedTypeSymbol)?.DelegateInvokeMethod;
                    convertible = formal != null && formal.Parameters.Length == callbacks[i].Parameters.Length;
                    for (int j = 0; convertible && j < formal.Parameters.Length; j++)
                        if (formal.Parameters[j].Type is ITypeParameterSymbol { TypeParameterKind: TypeParameterKind.Method } input)
                        {
                            bool objectInput = ObjectElement(callbacks[i].Parameters[j].Type);
                            (objectInput ? objects : typed).Add(input);
                            if (objectInput && StripExpressionParenthesis(args[i].Expression).HasAnnotations(GeneratedSourceSelector.GeneratedDelegate) == false)
                                authored.Add(input);
                        }
                }
                if (convertible == false) continue;
                objects.ExceptWith(typed);
                var roles = Enumerable.Range(0, args.Count).Where(i => callbacks[i] == null && m.Parameters[ParameterIndex(m, args, i)].Type is INamedTypeSymbol
                    { OriginalDefinition.SpecialType: SpecialType.System_Collections_Generic_IEnumerable_T, TypeArguments: [var element] } && objects.Contains(element) &&
                    (method != null || MayAdaptSource(args[i].Expression, authored.Contains(element)))).ToHashSet();
                if (agreed == null) agreed = roles; else if (agreed.SetEquals(roles) == false) return null;
            }
            return agreed?.Where(i => ObjectSourceNeeded(args[i].Expression)).ToHashSet() is { Count: > 0 } needed ? needed : null;
        }
        private bool MayAdaptSource(ExpressionSyntax source, bool authoredObjectCallback)
        {
            var original = _model.GetTypeInfo(source).Type;
            // Raven can supply a view for its own inferred callback. An authored callback keeps the native conversion diagnostic.
            return CannotSupplySequence(_model.Compilation, original) == false &&
                   (authoredObjectCallback == false || PreservesNativeElementType(original, _lowered(source) ?? original) == false);
        }

        // An explicit delegate cast has its type whether or not the enclosing call binds; a bare lambda or method group only when it binds.
        private IMethodSymbol CallbackInvoke(ExpressionSyntax e, bool bound) => ((StripExpressionParenthesis(e) is CastExpressionSyntax cast ? _model.GetTypeInfo(cast.Type).Type :
            bound && (StripExpressionParenthesis(e) is AnonymousFunctionExpressionSyntax || _model.GetSymbolInfo(StripExpressionParenthesis(e)).Symbol is IMethodSymbol) ? _model.GetTypeInfo(e).ConvertedType : null) as INamedTypeSymbol)?.DelegateInvokeMethod;
        // An authored function retains its converted delegate; query clauses are compiler functions and stay native.
        private bool ReturnedByAnonymousFunction(ExpressionSyntax value)
        {
            var operation = _model.GetOperation(StripExpressionParenthesis(value));
            while (operation?.Parent is IConversionOperation { IsImplicit: true } or IParenthesizedOperation) operation = operation.Parent;
            if (operation?.Parent is not IReturnOperation { Kind: OperationKind.Return } returned) return false;
            for (var owner = returned.Parent; owner != null; owner = owner.Parent)
                if (owner is IAnonymousFunctionOperation function) return function.IsImplicit == false;
                else if (owner is ILocalFunctionOperation) return false;
            return false;
        }
        private bool NeedsObjects(ITypeSymbol type) => type is null || type.TypeKind is TypeKind.Dynamic or TypeKind.Error ||
            _model.Compilation.ClassifyCommonConversion(type, _objectSequence).IsImplicit == false;
        // A source that already converts to IEnumerable<object> keeps its static binding; a dynamic value is checked at run time.
        private bool ObjectSourceNeeded(ExpressionSyntax source) => NeedsObjects(_lowered(source) ?? _model.GetTypeInfo(source).Type);
        private SeparatedSyntaxList<ArgumentSyntax> PrepareObjectSources(SeparatedSyntaxList<ArgumentSyntax> arguments, IEnumerable<int> positions)
        {
            if (positions == null) return arguments;
            foreach (int i in positions)
            {
                var argument = arguments[i];
                arguments = arguments.Replace(argument, argument.WithExpression(GeneratedSourceSelector.Adapt(argument.Expression, _helper, "PrepareSourceForObjectDelegate")));
            }
            return arguments;
        }
        private void CaptureCall(InvocationExpressionSyntax call)
        {
            if (_producers.Contains(call)) return;
            var method = _model.GetSymbolInfo(call).Symbol as IMethodSymbol;
            var args = call.ArgumentList.Arguments;
            if (CaptureSharedElement(call, method)) return;
            if (method?.ReducedFrom is { } from && from.Parameters[0].RefKind == RefKind.None && call.Expression is MemberAccessExpressionSyntax reduced &&
                (Origin(reduced.Expression) || _lowered(reduced.Expression)?.TypeKind == TypeKind.Dynamic))
            {
                bool objects = ObjectsType(method.ReceiverType) && ObjectSourceNeeded(reduced.Expression);
                bool dynamicArguments = args.Any(argument => _lowered(argument.Expression)?.TypeKind == TypeKind.Dynamic);
                if (objects == false && dynamicArguments == false && Retyped(reduced.Expression) == false && _lowered(reduced.Expression)?.TypeKind != TypeKind.Dynamic)
                    return;
                var target = SyntaxFactory.ParseExpression(method.ReducedFrom.ContainingType.ToDisplayString(Types));
                _rewrites[call] = n =>
                {
                    var c = (InvocationExpressionSyntax)n;
                    var a = (MemberAccessExpressionSyntax)c.Expression;
                    var receiver = objects ? View(a.Expression) : a.Expression;
                    if (dynamicArguments == false && Unnameable(method.ReceiverType) == false)
                    {
                        if (objects == false)
                            receiver = SyntaxFactory.ParenthesizedExpression(SyntaxFactory.CastExpression(Formal(method.ReceiverType), SyntaxFactory.ParenthesizedExpression(receiver)));
                        return ExpectTarget(c.WithExpression(a.WithExpression(receiver)), method.GetConstructedReducedFrom());
                    }
                    var rewritten = c.WithExpression(SyntaxFactory.MemberAccessExpression(SyntaxKind.SimpleMemberAccessExpression, target, a.Name))
                        .WithArgumentList(c.ArgumentList.WithArguments(c.ArgumentList.Arguments.Insert(0, SyntaxFactory.Argument(receiver))));
                    return objects && args.All(argument => _lowered(argument.Expression)?.TypeKind != TypeKind.Dynamic)
                        ? ExpectTarget(rewritten, method.GetConstructedReducedFrom()) : rewritten;
                };
                return;
            }
            var objectSources = ObjectElementSources(call, method);
            var positions = args.Select((a, i) => (a, i)).Where(v => IsValueArgument(v.a) && Origin(v.a.Expression)).Select(v => v.i).ToArray();
            if (positions.Length == 0)
            {
                if (objectSources != null) _rewrites[call] = n =>
                {
                    var c = (InvocationExpressionSyntax)n;
                    return c.WithArgumentList(c.ArgumentList.WithArguments(PrepareObjectSources(c.ArgumentList.Arguments, objectSources)));
                };
                return;
            }
            var group = _model.GetMemberGroup(call.Expression).OfType<IMethodSymbol>().ToList();
            if (group.Count == 0 && method != null) group.Add(method);
            var owner = _model.GetDeclaredSymbol(call.Ancestors().OfType<ClassDeclarationSyntax>().First());
            bool Customer(IMethodSymbol m) => SymbolEqualityComparer.Default.Equals(m.ContainingAssembly, _model.Compilation.Assembly) &&
                SymbolEqualityComparer.Default.Equals(m.ContainingType, owner) == false;
            if (group.Any(Customer))
            {
                var view = new HashSet<int>();
                var callbacks = CallbackTypes(args);
                // A proven contextual call keeps its full conversion graph, rather than only its callback type.
                // Native dispatch remains for independently typed arguments, so no overload ranking is implemented here.
                if (method != null && callbacks.Count != 0)
                {
                    var conversions = positions.ToDictionary(i => i, i => ArgumentContract(call, method.Parameters[ParameterIndex(method,args,i)], args[i]));
                    // Keep the native call when a contextual formal cannot be written.
                    if (conversions.Values.Any(type => ObjectsType(type) == false && Unnameable(type))) return;
                    _rewrites[call] = n =>
                    {
                        var c = (InvocationExpressionSyntax)n;
                        var arguments = RewriteArguments(c.ArgumentList.Arguments, args, new HashSet<int>(), callbacks);
                        foreach (var pair in conversions)
                        {
                            var argument = arguments[pair.Key];
                            var value = ObjectsType(pair.Value) ? View(argument.Expression) :
                                SyntaxFactory.CastExpression(Formal(pair.Value), SyntaxFactory.ParenthesizedExpression(argument.Expression));
                            arguments = arguments.Replace(argument, argument.WithExpression(value));
                        }
                        return c.WithArgumentList(c.ArgumentList.WithArguments(arguments));
                    };
                    return;
                }
                var tokens = positions.Where(i => view.Contains(i) == false && DynamicEmission(args[i].Expression)).ToHashSet();
                if (group.Count == 1 && Columns(group[0], args, positions.Where(i => view.Contains(i) == false && Boxable(args[i].Expression)).ToHashSet()) is { } only)
                    view.UnionWith(positions.Where(i => only.Contains(ParameterIndex(group[0], args, i))));
                var receiver = Receiver(call, group);
                bool forwardable = group.Count > 1 && group.All(Customer) && group.All(m => SymbolEqualityComparer.Default.Equals(m.ContainingType, group[0].ContainingType));
                string site = forwardable && group.Any(m => Columns(m, args, tokens) != null) ? Forward(group, call.Expression, constructor: false,
                    columns: m => Columns(m, args, tokens) is { } adapted ? new Bridge(null, adapted, new HashSet<int>()) : null, receiver: receiver, fallbackContract: method,
                    written: args, dynamicResult: _model.GetTypeInfo(call).Type?.TypeKind == TypeKind.Dynamic,
                    discardedResult: _model.GetOperation(call)?.Parent is IExpressionStatementOperation) : null;
                _rewrites[call] = n =>
                {
                    var c = (InvocationExpressionSyntax)n;
                    c = c.WithArgumentList(c.ArgumentList.WithArguments(RewriteArguments(c.ArgumentList.Arguments, args, view, callbacks)));
                    if (site == null) return c;
                    var rewritten = c.ArgumentList.Arguments;
                    foreach (int i in tokens)
                    {
                        var argument = rewritten[i];
                        rewritten = rewritten.Replace(argument, argument.WithExpression(ExpectSequenceArgument(argument.Expression)));
                    }
                    if (receiver != null)
                        rewritten = rewritten.Insert(0, SyntaxFactory.Argument(((MemberAccessExpressionSyntax)c.Expression).Expression));
                    return c.WithExpression(SyntaxFactory.ParseExpression(site + TypeArguments(((MemberAccessExpressionSyntax)call.Expression).Name)))
                        .WithArgumentList(c.ArgumentList.WithArguments(rewritten));
                };
                return;
            }
            bool linq = call.Expression is MemberAccessExpressionSyntax access &&
                SymbolEqualityComparer.Default.Equals(_model.GetSymbolInfo(access.Expression).Symbol, _linqType);
            bool helper = call.Expression is MemberAccessExpressionSyntax helperAccess &&
                SymbolEqualityComparer.Default.Equals(_model.GetSymbolInfo(helperAccess.Expression).Symbol, _helperType);
            var callbackTypes = CallbackTypes(args);
            bool objectCallback = args.Any(a => _model.GetTypeInfo(a.Expression).ConvertedType is INamedTypeSymbol
                { DelegateInvokeMethod.Parameters: [var first, ..] } && ObjectElement(first.Type));
            var objectViews = positions.Where(i => objectCallback && method != null && ParameterIndex(method,args,i) is int k && k >= 0 && ObjectsType(method.Parameters[k].Type)).ToHashSet();
            bool explicitObjects = call.Expression is MemberAccessExpressionSyntax { Name: GenericNameSyntax generic } &&
                generic.TypeArgumentList.Arguments.Any(t => ObjectElement(_model.GetTypeInfo(t).Type));
            if (explicitObjects)
            {
                var contracts = method != null ? new[] { method } :
                    _model.GetSymbolInfo(call).CandidateSymbols.OfType<IMethodSymbol>().Where(m => Accepts(m, args)).ToArray();
                objectViews.UnionWith(positions.Where(i => contracts.Length != 0 && contracts.All(m =>
                    ParameterIndex(m, args, i) is int k && k >= 0 && k < m.Parameters.Length && ObjectsType(method != null ? ArgumentContract(call, m.Parameters[k], args[i]) : ElementContract(m.Parameters[k])))));
            }
            if (linq == false && helper == false && group.Count == 1 &&
                Columns(group[0], args, positions.Where(i => objectViews.Contains(i) == false && Boxable(args[i].Expression)).ToHashSet()) is { } single)
                objectViews.UnionWith(positions.Where(i => single.Contains(ParameterIndex(group[0], args, i))));
            _rewrites[call] = n =>
            {
                var c = (InvocationExpressionSyntax)n;
                var arguments = RewriteArguments(c.ArgumentList.Arguments, args, objectViews, callbackTypes);
                return c.WithArgumentList(c.ArgumentList.WithArguments(PrepareObjectSources(arguments, objectSources?.Except(objectViews))));
            };
        }
        private bool DynamicEmission(ExpressionSyntax original)
        {
            if (StripExpressionParenthesis(original) is CastExpressionSyntax neutral && ObjectElement(_model.GetTypeInfo(neutral.Type).Type))
                return _model.GetTypeInfo(neutral.Type).Type.TypeKind == TypeKind.Dynamic;
            return Settled(original) && _lowered(original)?.TypeKind == TypeKind.Dynamic;
        }
        private bool Boxable(ExpressionSyntax expression) => DynamicEmission(expression) || Settled(expression) && _lowered(expression) is INamedTypeSymbol
            { OriginalDefinition.SpecialType: SpecialType.System_Collections_Generic_IEnumerable_T, TypeArguments: [{ IsValueType: true }] };
        private HashSet<int> Columns(IMethodSymbol method, SeparatedSyntaxList<ArgumentSyntax> args, HashSet<int> tokens)
        {
            var result = new HashSet<int>();
            foreach (var feeders in Enumerable.Range(0, args.Count).GroupBy(i => ParameterIndex(method, args, i)).Where(g => g.Key >= 0))
            {
                if (ObjectsType(ElementContract(method.Parameters[feeders.Key])) == false) continue;
                int own = feeders.Count(tokens.Contains);
                if (own == feeders.Count()) result.Add(feeders.Key);
                else if (own != 0) return null;
            }
            return result.Count == 0 ? null : result;
        }
        private ITypeSymbol Receiver(InvocationExpressionSyntax call, List<IMethodSymbol> group)
        {
            if (group.Any(m => m.IsStatic) || call.Expression is not MemberAccessExpressionSyntax access ||
                access.Expression is ThisExpressionSyntax or BaseExpressionSyntax || _model.GetSymbolInfo(access.Expression).Symbol is INamedTypeSymbol)
                return null;
            var type = _model.GetTypeInfo(access.Expression).Type;
            return type is { TypeKind: TypeKind.Class or TypeKind.Interface, IsRefLikeType: false } && Unnameable(type) == false &&
                _model.Compilation.IsSymbolAccessibleWithin(type, _model.Compilation.Assembly) ? type : null;
        }
        private Dictionary<int, ITypeSymbol> CallbackTypes(SeparatedSyntaxList<ArgumentSyntax> args)
        {
            var result = new Dictionary<int, ITypeSymbol>();
            for (int i = 0; i < args.Count; i++)
            {
                var expression = StripExpressionParenthesis(args[i].Expression);
                if (expression is AnonymousFunctionExpressionSyntax || _model.GetSymbolInfo(expression).Symbol is IMethodSymbol)
                    if (_model.GetTypeInfo(expression).ConvertedType is INamedTypeSymbol { TypeKind: TypeKind.Delegate } type && Unnameable(type) == false)
                        result[i] = type;
            }
            return result;
        }
        private SeparatedSyntaxList<ArgumentSyntax> RewriteArguments(SeparatedSyntaxList<ArgumentSyntax> args, SeparatedSyntaxList<ArgumentSyntax> original, HashSet<int> view, Dictionary<int, ITypeSymbol> callbacks)
        {
            for (int i = 0; i < args.Count; i++)
            {
                var a = args[i]; var e = a.Expression;
                if (view.Contains(i)) e = View(e);
                if (callbacks.TryGetValue(i, out var type))
                    e = SyntaxFactory.CastExpression(SyntaxFactory.ParseTypeName(type.ToDisplayString(Types)), SyntaxFactory.ParenthesizedExpression(e));
                args = args.Replace(a, a.WithExpression(e));
            }
            return args;
        }
        private void CaptureConstruction(BaseObjectCreationExpressionSyntax creation)
        {
            if (creation.ArgumentList == null)
                return;
            var args = creation.ArgumentList.Arguments;
            var positions = args.Select((a, i) => (a, i)).Where(v => IsValueArgument(v.a) && Origin(v.a.Expression)).Select(v => v.i).ToArray();
            if (positions.Length == 0 || _model.GetTypeInfo(creation).Type is not INamedTypeSymbol type)
                return;
            var group = type.InstanceConstructors.Where(m => _model.Compilation.IsSymbolAccessibleWithin(m, _model.GetEnclosingSymbol(creation.SpanStart).ContainingType)).ToList();
            var callbacks = CallbackTypes(args);
            if (callbacks.Count != 0 && _model.GetSymbolInfo(creation).Symbol is IMethodSymbol contextual)
            {
                _rewrites[creation] = n =>
                {
                    var c = (BaseObjectCreationExpressionSyntax)n;
                    var arguments = RewriteArguments(c.ArgumentList.Arguments, args, new HashSet<int>(), callbacks);
                    foreach (int i in positions)
                    {
                        var parameter = ArgumentContract(creation, contextual.Parameters[ParameterIndex(contextual, args, i)], args[i]);
                        var argument = arguments[i];
                        var value = ObjectsType(parameter) ? View(argument.Expression) : SyntaxFactory.CastExpression(Formal(parameter), SyntaxFactory.ParenthesizedExpression(argument.Expression));
                        arguments = arguments.Replace(argument, argument.WithExpression(value));
                    }

                    return c.WithArgumentList(c.ArgumentList.WithArguments(arguments));
                };
                return;
            }

            // An unchanged, bound construction keeps the compiler's selection at its written site.
            IMethodSymbol bound = _model.GetSymbolInfo(creation).Symbol as IMethodSymbol;
            bool kept = bound != null && args.All(argument => Retyped(argument.Expression) == false && _lowered(argument.Expression)?.TypeKind != TypeKind.Dynamic);
            var tokens = positions.ToHashSet();
            string site = kept ? null : Forward(group, SyntaxFactory.ParseTypeName(type.ToDisplayString(Types)), constructor: true, creation.Initializer,
                columns: m => Columns(m, args, tokens) is { } adapted ? new Bridge(null, adapted, new HashSet<int>()) : null,
                fallbackContract: bound, written: args);
            _rewrites[creation] = n =>
            {
                var c = (BaseObjectCreationExpressionSyntax)n;
                var list = c.ArgumentList.WithArguments(RewriteArguments(c.ArgumentList.Arguments, args, new HashSet<int>(), callbacks));
                if (site == null)
                    return kept ? ExpectTarget(c.WithArgumentList(list), bound) : c.WithArgumentList(list);
                var constructed = SyntaxFactory.InvocationExpression(SyntaxFactory.ParseExpression(site), list);
                var selected = SyntaxFactory.ParenthesizedExpression(SyntaxFactory.CastExpression(SyntaxFactory.ParseTypeName(c.Initializer == null ? Render(type) : _selections[site].Carrier), constructed));
                ExpressionSyntax result = c.Initializer == null ? selected : InitializeAtCaller(site, selected, c);
                bool discarded = creation.Parent is ExpressionStatementSyntax ||
                    creation.Parent is LambdaExpressionSyntax lambda && _model.GetTypeInfo(lambda).ConvertedType is INamedTypeSymbol { DelegateInvokeMethod.ReturnsVoid: true } ||
                    creation.Parent is ArrowExpressionClauseSyntax arrow && _model.GetDeclaredSymbol(arrow.Parent) is IMethodSymbol { ReturnsVoid: true } ||
                    creation.Parent is ForStatementSyntax loop && (loop.Initializers.Contains(creation) || loop.Incrementors.Contains(creation));
                return discarded ? SyntaxFactory.InvocationExpression(SyntaxFactory.ParseExpression(DiscardTarget()), SyntaxFactory.ArgumentList(SyntaxFactory.SingletonSeparatedList(SyntaxFactory.Argument(result)))) : result;
            };
        }
        private ExpressionSyntax InitializeAtCaller(string site, ExpressionSyntax selected, BaseObjectCreationExpressionSyntax original)
        {
            var plan = _selections[site];
            var initializer = original.Initializer;
            if (plan.Outs.Count != 0)
            {
                var replacements = initializer.GetAnnotatedNodes("ConstructorOut").OfType<DeclarationExpressionSyntax>()
                    .Where(d => d.GetAnnotations("ConstructorOut").Any(a => plan.Outs.Any(o => o.Id == a.Data))).ToList();
                initializer = initializer.ReplaceNodes(replacements, (before, _) => SyntaxFactory.IdentifierName(((SingleVariableDesignationSyntax)before.Designation).Identifier));
                var arguments = new List<ArgumentSyntax>
                {
                    SyntaxFactory.Argument(selected)
                };
                foreach (var output in plan.Outs)
                    arguments.Add(SyntaxFactory.Argument(SyntaxFactory.DeclarationExpression(SyntaxFactory.ParseTypeName(output.Type.ToDisplayString(Types)), SyntaxFactory.SingleVariableDesignation(output.Name))).WithRefKindKeyword(SyntaxFactory.Token(SyntaxKind.OutKeyword)));
                selected = SyntaxFactory.InvocationExpression(SyntaxFactory.ParseExpression(plan.Carrier + "." + plan.Scope), SyntaxFactory.ArgumentList(SyntaxFactory.SeparatedList(arguments)));
            }

            var arms = new List<SwitchExpressionArmSyntax>();
            for (int i = 0; i < plan.Fields.Count; i++)
            {
                string name = Fresh("__selected");
                var pattern = SyntaxFactory.ParseExpression("__input switch { { " + plan.Tag + ": " + (i + 1) + " } " + name + " => 0 }").DescendantNodes().OfType<SwitchExpressionArmSyntax>().Single().Pattern;
                var arguments = plan.Fields[i].Select(field => SyntaxFactory.Argument(SyntaxFactory.ParseExpression(name + "." + field)));
                var type = plan.Constructors[i].ContainingType;
                var body = SyntaxFactory.ObjectCreationExpression(SyntaxFactory.ParseTypeName(type.ToDisplayString(Types)))
                    .WithArgumentList(SyntaxFactory.ArgumentList(SyntaxFactory.SeparatedList(arguments))).WithInitializer(initializer);
                body = (ObjectCreationExpressionSyntax)ExpectTarget(body, plan.Constructors[i]);
                arms.Add(SyntaxFactory.SwitchExpressionArm(pattern, body));
            }

            arms.Add(SyntaxFactory.SwitchExpressionArm(SyntaxFactory.DiscardPattern(), SyntaxFactory.ThrowExpression(SyntaxFactory.ObjectCreationExpression(SyntaxFactory.ParseTypeName(_frameworkPrefix + "System.InvalidOperationException")).WithArgumentList(SyntaxFactory.ArgumentList()))));
            return SyntaxFactory.ParenthesizedExpression(SyntaxFactory.SwitchExpression(selected, SyntaxFactory.SeparatedList(arms)));
        }
        private string Constraints(IEnumerable<ITypeParameterSymbol> parameters, IReadOnlyDictionary<ITypeParameterSymbol, string> names = null) => string.Concat(parameters.Select(t =>
        {
            var terms = new List<string>();
            if (t.HasUnmanagedTypeConstraint) terms.Add("unmanaged");
            else if (t.HasValueTypeConstraint) terms.Add("struct");
            else if (t.HasReferenceTypeConstraint) terms.Add("class");
            else if (t.HasNotNullConstraint) terms.Add("notnull");
            terms.AddRange(t.ConstraintTypes.Select(c => Render(c, names)));
            if (t.HasConstructorConstraint && t.HasValueTypeConstraint == false) terms.Add("new()");
            return terms.Count == 0 ? "" : " where " + ParameterName(t, names) + " : " + string.Join(",", terms);
        }));
        // A rendered type also names its array element, type arguments and containing types.
        private static bool Names(ITypeSymbol type, Func<ITypeSymbol, bool> match) => match(type) ||
            type is IArrayTypeSymbol array && Names(array.ElementType, match) ||
            type is INamedTypeSymbol n && (n.TypeArguments.Any(argument => Names(argument, match)) || n.ContainingType != null && Names(n.ContainingType, match));
        private static bool ContainsAnonymous(ITypeSymbol type) => Names(type, t => t.IsAnonymousType);
        private static bool Unnameable(ITypeSymbol type) => Names(type, t => t.IsAnonymousType || UseIsError(t));
        private static bool UnnameableConstraint(IEnumerable<ITypeParameterSymbol> parameters) => parameters.Any(t => t.ConstraintTypes.Any(Unnameable));
        // Preserve the original call when mirroring a member would introduce a compiler error.
        private static bool UseIsError(ISymbol symbol) => symbol.GetAttributes().Any(a => a.AttributeClass?.ToDisplayString() switch
        {
            "System.ObsoleteAttribute" => a.ConstructorArguments is [_, { Value: true }],
            "System.Diagnostics.CodeAnalysis.ExperimentalAttribute" => true,
            _ => false
        });

        private static bool SetsRequiredMembers(IMethodSymbol constructor) => constructor.GetAttributes().Any(a =>
            a.AttributeClass?.ToDisplayString() == "System.Diagnostics.CodeAnalysis.SetsRequiredMembersAttribute");

        // An override sets the slot its base property declared.
        private static ISymbol RequiredMemberSlot(ISymbol member)
        {
            while (member is IPropertySymbol { OverriddenProperty: { } overridden })
                member = overridden;
            return member.OriginalDefinition;
        }

        private bool UnsetRequiredMembers(INamedTypeSymbol type, InitializerExpressionSyntax initializer)
        {
            HashSet<ISymbol> required = new(SymbolEqualityComparer.Default);
            for (INamedTypeSymbol current = type; current != null; current = current.BaseType)
                foreach (ISymbol member in current.GetMembers())
                    if (member is IPropertySymbol { IsRequired: true } or IFieldSymbol { IsRequired: true })
                        required.Add(RequiredMemberSlot(member));
            if (required.Count != 0 && initializer is { RawKind: (int)SyntaxKind.ObjectInitializerExpression })
                foreach (AssignmentExpressionSyntax assignment in initializer.Expressions.OfType<AssignmentExpressionSyntax>())
                    if (assignment.Right is not InitializerExpressionSyntax && _model.GetSymbolInfo(assignment.Left).Symbol is { } target)
                        required.Remove(RequiredMemberSlot(target));
            return required.Count != 0;
        }

        // Caller-info defaults and argument-dependent handlers must be constructed at the written call.
        private static bool CallerInfo(IParameterSymbol parameter) => parameter.GetAttributes().Any(a => a.AttributeClass?.ToDisplayString() is
            "System.Runtime.CompilerServices.CallerMemberNameAttribute" or "System.Runtime.CompilerServices.CallerFilePathAttribute" or
            "System.Runtime.CompilerServices.CallerLineNumberAttribute" or "System.Runtime.CompilerServices.CallerArgumentExpressionAttribute");
        // The compiler reads argument text before its call is re-emitted.
        internal static Dictionary<SyntaxNode, Func<SyntaxNode, SyntaxNode>> CallerArguments(SemanticModel model, IEnumerable<SyntaxNode> changed, string helper)
        {
            var result = new Dictionary<SyntaxNode, Func<SyntaxNode, SyntaxNode>>();
            foreach (var call in changed.SelectMany(node => node.AncestorsAndSelf()).Distinct()
                .Where(node => node is ExpressionSyntax && ArgumentsOf(node) != null))
            {
                var operation = model.GetOperation(call);
                ISymbol target = (ISymbol)(operation as IInvocationOperation)?.TargetMethod ??
                    (operation as IObjectCreationOperation)?.Constructor ?? (ISymbol)(operation as IPropertyReferenceOperation)?.Property;
                // Dynamic calls and dynamic indexers receive declared defaults from the DLR.
                if (target == null) continue;
                var bound = BoundArguments(operation);
                var named = new List<ArgumentSyntax>();
                foreach (var omitted in bound.Where(a => a.ArgumentKind == ArgumentKind.DefaultValue && CallerArgumentSource(a.Parameter) != null))
                {
                    // Repeat every compiler-supplied value, including dependent null defaults.
                    var value = omitted.Value;
                    while (value.ConstantValue.HasValue == false && value is IConversionOperation { Conversion: { IsImplicit: true, IsUserDefined: false } } conversion)
                        value = conversion.Operand;
                    var type = omitted.Parameter.Type;
                    if (value.ConstantValue is not { HasValue: true, Value: null or string } || Unnameable(type)) continue;
                    var text = (string)value.ConstantValue.Value;
                    if (text != null && bound.FirstOrDefault(a => a.Parameter?.Name == CallerArgumentSource(omitted.Parameter)) is { ArgumentKind: ArgumentKind.Explicit } source)
                    {
                        var written = source.Syntax is ArgumentSyntax argument ? argument.Expression : (ExpressionSyntax)source.Syntax;
                        // Restore the text of the released top-level sequence conversion.
                        var markers = written.DescendantNodesAndSelf().OfType<InvocationExpressionSyntax>()
                            .Where(d => d.Expression.ToString() == "Enumerable.Distinct" && GeneratedSourceSelector.IsBoundaryOperand(d, helper))
                            .ToDictionary(d => (SyntaxNode)d.Ancestors().OfType<InvocationExpressionSyntax>().First(), d => d.ToString());
                        if (markers.Count != 0)
                            text = StripExpressionParenthesis((ExpressionSyntax)written.ReplaceNodes(markers.Keys, (original, _) =>
                                SyntaxFactory.ParseExpression("((IEnumerable<dynamic>)" + markers[original] + ")").WithTriviaFrom(original))).ToString();
                    }
                    ExpressionSyntax literal = text == null ? SyntaxFactory.LiteralExpression(SyntaxKind.NullLiteralExpression)
                        : SyntaxFactory.LiteralExpression(SyntaxKind.StringLiteralExpression, SyntaxFactory.Literal(text));
                    if (text == null || type.SpecialType != SpecialType.System_String)
                        literal = SyntaxFactory.CastExpression(Formal(type), literal);
                    named.Add(SyntaxFactory.Argument(literal)
                        .WithNameColon(SyntaxFactory.NameColon((IdentifierNameSyntax)SyntaxFactory.ParseExpression(Identifier(omitted.Parameter.Name)))));
                }
                if (named.Count == 0) continue;
                var supplied = named.ToArray();
                var casts = new Dictionary<int, TypeSyntax>();
                // Supplying an omitted argument must not make a different overload win.
                if (BindsCallerArguments(model, call, supplied, casts, target) == false)
                {
                    var written = ArgumentsOf(call).Arguments;
                    for (int i = 0; i < written.Count; i++)
                        if (bound.FirstOrDefault(a => a.Syntax == written[i]) is
                            { ArgumentKind: ArgumentKind.Explicit, InConversion: { IsImplicit: true, IsUserDefined: false } } argument &&
                            argument.Parameter.RefKind == RefKind.None && HandlerArguments(argument.Parameter) == false && Unnameable(argument.Parameter.Type) == false)
                            casts[i] = Formal(argument.Parameter.Type);
                    if (BindsCallerArguments(model, call, supplied, casts, target) == false) continue;
                }
                result.Add(call, node => WithCallerArguments(node, supplied, casts));
            }
            return result;
        }
        private static bool BindsCallerArguments(SemanticModel model, SyntaxNode call, ArgumentSyntax[] named, Dictionary<int, TypeSyntax> casts, ISymbol target)
        {
            // The member-level statement supplies target types, lambda parameters and return conversions.
            StatementSyntax statement = call.Ancestors().OfType<StatementSyntax>().FirstOrDefault(candidate =>
                candidate.Ancestors().TakeWhile(parent => parent is not MemberDeclarationSyntax)
                    .Any(parent => parent is AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax) == false);
            if (statement == null)
                return false;

            SyntaxAnnotation annotation = new SyntaxAnnotation();
            StatementSyntax replacement = statement.ReplaceNode(call, WithCallerArguments(call, named, casts).WithAdditionalAnnotations(annotation));
            return model.TryGetSpeculativeSemanticModel(statement.SpanStart, replacement, out SemanticModel contextual) &&
                contextual.GetSymbolInfo((ExpressionSyntax)replacement.GetAnnotatedNodes(annotation).Single()).Symbol is { } selected &&
                SymbolEqualityComparer.Default.Equals(selected is IMethodSymbol { ReducedFrom: not null } reduced ? reduced.GetConstructedReducedFrom() : selected, target);
        }

        // The written argument list the compiler reads caller-argument text from.
        private static BaseArgumentListSyntax ArgumentsOf(SyntaxNode call) => call.ChildNodes().OfType<BaseArgumentListSyntax>().SingleOrDefault();

        private static SyntaxNode WithCallerArguments(SyntaxNode call, ArgumentSyntax[] named, Dictionary<int, TypeSyntax> casts)
        {
            BaseArgumentListSyntax list = ArgumentsOf(call) ?? throw new InvalidOperationException("A call with compiler-supplied argument text was forwarded.");
            var arguments = list.Arguments;
            foreach (var (i, type) in casts)
                arguments = arguments.Replace(arguments[i], arguments[i].WithExpression(
                    SyntaxFactory.CastExpression(type, SyntaxFactory.ParenthesizedExpression(arguments[i].Expression))));
            return call.ReplaceNode(list, list.WithArguments(arguments.AddRange(named)));
        }
        private static string CallerArgumentSource(IParameterSymbol parameter) => parameter.GetAttributes().FirstOrDefault(a =>
            a.AttributeClass?.ToDisplayString() == "System.Runtime.CompilerServices.CallerArgumentExpressionAttribute")?.ConstructorArguments.FirstOrDefault().Value as string;
        private static bool HandlerArguments(IParameterSymbol parameter) => parameter.GetAttributes().Any(a =>
            a.AttributeClass?.ToDisplayString() == "System.Runtime.CompilerServices.InterpolatedStringHandlerArgumentAttribute");
        private bool NeedsWrittenCall(IMethodSymbol method, SeparatedSyntaxList<ArgumentSyntax> written)
        {
            var supplied = Enumerable.Range(0, written.Count).Select(i => ParameterIndex(method, written, i)).ToHashSet();
            return method.Parameters.Any(p => supplied.Contains(p.Ordinal) ? HandlerArguments(p) : CallerInfo(p));
        }
        // A declaration can repeat null or a primitive constant of the parameter's own type.
        // Other metadata defaults keep the original call.
        private string DefaultLiteral(IParameterSymbol parameter, IReadOnlyDictionary<ITypeParameterSymbol, string> names = null)
        {
            object value = parameter.ExplicitDefaultValue;
            if (value == null) return "default(" + Render(parameter.Type, names) + ")";
            ITypeSymbol type = parameter.Type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T, TypeArguments: [var underlying] } ? underlying : parameter.Type;
            ITypeSymbol constant = type is INamedTypeSymbol { EnumUnderlyingType: { } enumUnderlying } ? enumUnderlying : type;
            SpecialType written = value switch
            {
                bool => SpecialType.System_Boolean, char => SpecialType.System_Char, string => SpecialType.System_String,
                sbyte => SpecialType.System_SByte, byte => SpecialType.System_Byte, short => SpecialType.System_Int16, ushort => SpecialType.System_UInt16,
                int => SpecialType.System_Int32, uint => SpecialType.System_UInt32, long => SpecialType.System_Int64, ulong => SpecialType.System_UInt64,
                _ => SpecialType.None
            };
            if (written == SpecialType.None || written != constant.SpecialType) return null;
            string literal = Microsoft.CodeAnalysis.CSharp.SymbolDisplay.FormatPrimitive(value, quoteStrings: true, useHexadecimalNumbers: false);
            return type.TypeKind == TypeKind.Enum ? "(" + Render(type, names) + ")(" + literal + ")" : literal;
        }
        private sealed class ConstructorSelection
        {
            internal string Tag, Scope, Carrier;
            internal readonly List<string[]> Fields = new();
            internal readonly List<IMethodSymbol> Constructors = new();
            internal readonly List<(string Id, ITypeSymbol Type, SyntaxToken Name)> Outs = new();
        }
        private readonly Dictionary<string, ConstructorSelection> _selections = new();
        private readonly Dictionary<SyntaxNode,string> _outDeclarations = new();
        internal string Fresh(string name)
        {
            while (_identifiers.Add(name) == false)
                name += "_";

            return name;
        }
        private static string TypeArguments(SimpleNameSyntax original) => original is GenericNameSyntax generic ? generic.TypeArgumentList.ToString() : "";
        // Only out-argument locals can be hoisted; nested function locals keep their own scope.
        private static IEnumerable<SingleVariableDesignationSyntax> InitializerLocals(InitializerExpressionSyntax initializer) =>
            initializer.DescendantNodes(node => node is not AnonymousFunctionExpressionSyntax && node is not LocalFunctionStatementSyntax)
                .OfType<SingleVariableDesignationSyntax>();

        private static bool HoistedOut(SingleVariableDesignationSyntax designation) =>
            designation.Parent is DeclarationExpressionSyntax { Parent: ArgumentSyntax { RefKindKeyword.RawKind: (int)SyntaxKind.OutKeyword } };

        private string Forward(List<IMethodSymbol> group, ExpressionSyntax expression, bool constructor, InitializerExpressionSyntax initializer = null,
            Func<IMethodSymbol, Bridge> columns = null, ITypeSymbol receiver = null, IMethodSymbol fallbackContract = null, SeparatedSyntaxList<ArgumentSyntax> written = default, bool dynamicResult = false, bool discardedResult = false)
        {
            // Generate call-local forwarding in the index assembly; actual signatures, no body inspection.
            if (constructor == false && (expression is not MemberAccessExpressionSyntax ||
                (receiver == null ? group.Any(m => m.IsStatic == false) : group.Any(m => m.IsStatic)))) return null;
            if (constructor == false && group.Any(m => SymbolEqualityComparer.Default.Equals(m.ContainingType, group[0].ContainingType) == false)) return null;
            if (group.Any(m => UseIsError(m) || NeedsWrittenCall(m, written) || m.Parameters.Any(p => p.RefKind != RefKind.None) || m.ReturnsByRef || m.ReturnsByRefReadonly ||
                m.Parameters.Any(p => ContainsAnonymous(p.Type) || p.HasExplicitDefaultValue && DefaultLiteral(p) == null))) return null;
            bool need = group.Any(m => columns?.Invoke(m) != null);
            if (need == false) return null;
            // Every copied constructor is compiled; keep the written construction when a copy would leave a required member unset.
            if (constructor && group.Any(m => SetsRequiredMembers(m) == false) && UnsetRequiredMembers(group[0].ContainingType, initializer)) return null;
            var origin = group[0].ContainingType;
            bool genericOwner = origin.IsGenericType && group.All(m => SymbolEqualityComparer.Default.Equals(m.ContainingType, origin));
            IMethodSymbol Mirror(IMethodSymbol method) => genericOwner ? method.OriginalDefinition : method.IsGenericMethod ? method.ConstructedFrom : method;
            if (group.Select(Mirror).Any(m => Unnameable(m.ReturnType) || Open(m) && UnnameableConstraint(m.TypeParameters) || m.Parameters.Any(p => Unnameable(p.Type)))) return null;
            // The proxy repeats the owner chain with its type arguments and constraints.
            for (var owner = origin; owner != null; owner = owner.ContainingType)
                if (Unnameable(owner) || UnnameableConstraint(owner.OriginalDefinition.TypeParameters)) return null;
            // Keep the native construction when its initializer cannot be represented by the existing carrier.
            if (initializer != null && InitializerLocals(initializer).Any(designation => HoistedOut(designation) == false ||
                _model.GetDeclaredSymbol(designation) is not ILocalSymbol { Type: var type } || Unnameable(type) ||
                type.TypeKind == TypeKind.Error || type.IsRefLikeType || type.TypeKind == TypeKind.Pointer)) return null;
            // A constructor carrier stores every argument of the group in ordinary struct fields.
            if (constructor && initializer != null && group.Select(Mirror).Any(method => method.Parameters.Any(parameter =>
                parameter.Type.IsRefLikeType || parameter.Type.TypeKind is TypeKind.Pointer or TypeKind.FunctionPointer))) return null;
            string namespaceName = "__RavenBoundSite" + _site++;
            while (_identifiers.Add(namespaceName) == false) namespaceName += "_";
            string methodName = constructor ? Fresh("__Create") : Identifier(group[0].Name);
            string originalNamespace = origin.ContainingNamespace.IsGlobalNamespace ? "" : string.Join(".", origin.ContainingNamespace.ToDisplayString().Split('.').Select(Identifier));
            string proxyNamespace = namespaceName + (originalNamespace.Length == 0 ? "" : "." + originalNamespace);
            var chain = new List<INamedTypeSymbol>();
            for (INamedTypeSymbol type = origin; type != null; type = type.ContainingType)
                chain.Insert(0, type);
            // Proxy declarations use distinct names for symbols from each enclosing generic scope.
            foreach (var method in group.Select(Mirror))
            {
                _identifiers.Add(method.Name);
                foreach (var parameter in method.TypeParameters)
                    _identifiers.Add(parameter.Name);
                foreach (var parameter in method.Parameters)
                    _identifiers.Add(parameter.Name);
            }
            var ownerNames = new Dictionary<ITypeParameterSymbol, string>(SymbolEqualityComparer.Default);
            foreach (var owner in chain)
                foreach (var parameter in owner.TypeParameters)
                    ownerNames[parameter.OriginalDefinition] = Identifier(Fresh(parameter.Name));
            string ProxyName(INamedTypeSymbol t) => Identifier(t.Name) + (t.Arity == 0 ? "" : "<" + string.Join(",",t.TypeArguments.Select(a => a.ToDisplayString(Types))) + ">");
            string DeclarationName(INamedTypeSymbol t) => Identifier(t.Name) + TypeParameterList(t.TypeParameters, ownerNames);
            string proxyType = "global::" + proxyNamespace + "." + string.Join(".",chain.Select(ProxyName));
            string site = proxyType + "." + methodName;
            var members = new List<MemberDeclarationSyntax>();
            var bridgeMembers = new List<MemberDeclarationSyntax>();
            var carrierMembers = new List<MemberDeclarationSyntax>();
            string carrierName = null, carrierDecl = null;
            string self = receiver == null ? null : Fresh("__self");
            ConstructorSelection selection = null;
            if (constructor && initializer != null)
            {
                carrierName = Fresh("__RavenCarrier");
                carrierDecl = carrierName + TypeParameterList(origin.TypeParameters, ownerNames);
                string carrierReference = "global::" + proxyNamespace + "." + string.Join(".", chain.Take(chain.Count - 1).Select(ProxyName).Append(carrierName + (origin.Arity == 0 ? "" : "<" + string.Join(",", origin.TypeArguments.Select(argument => argument.ToDisplayString(Types))) + ">")));
                selection = new ConstructorSelection
                {
                    Tag = Fresh("__constructor"),
                    Scope = Fresh("__scope"),
                    Carrier = carrierReference
                };
                _selections[site] = selection;
                carrierMembers.Add(SyntaxFactory.ParseMemberDeclaration("public readonly int " + selection.Tag + ";"));
                foreach (SingleVariableDesignationSyntax designation in InitializerLocals(initializer).Where(HoistedOut))
                {
                    var declaration = (DeclarationExpressionSyntax)designation.Parent;
                    // The enclosing carrier is captured first and owns the declaration's original scope.
                    if (_outDeclarations.ContainsKey(declaration))
                        continue;
                    ITypeSymbol type = ((ILocalSymbol)_model.GetDeclaredSymbol(designation)).Type;
                    string id = Fresh("__outDeclaration");
                    _outDeclarations[declaration] = id;
                    _rewrites[declaration] = node => node.WithAdditionalAnnotations(new SyntaxAnnotation("ConstructorOut", id));
                    selection.Outs.Add((id, type, designation.Identifier));
                }
            }
            var signatures = new HashSet<string>();
            var fallbacks = new Dictionary<string, (Bridge Shape, List<IMethodSymbol> Targets)>();
            foreach (var m0 in group)
            {
                var m = Mirror(m0);
                if (selection != null)
                {
                    var names = new List<string>();
                    foreach (var parameter in m.Parameters)
                    {
                        string name = Fresh("__argument");
                        names.Add(name);
                        string typeName = parameter.Type.TypeKind == TypeKind.Dynamic ? "object" : Render(parameter.Type, ownerNames);
                        carrierMembers.Add(SyntaxFactory.ParseMemberDeclaration("public readonly " + typeName + " " + name + ";"));
                    }

                    selection.Fields.Add(names.ToArray());
                    selection.Constructors.Add(m0);
                }

                Add(m, false);
                if (columns?.Invoke(m0)is { } shape && Accepts(m0, written))
                {
                    // A customer fallback calls its open method; a shared-element fallback calls the T = object construction of the same overload.
                    var target = shape.Target ?? m;
                    string key = (Open(target) ? target.Arity : 0) + "(" + string.Join(",", target.Parameters.Select(parameter => (parameter.IsParams ? "params " : "") + (shape.Sequences.Contains(parameter.Ordinal) || ElementContract(parameter).SpecialType == SpecialType.System_Collections_IEnumerable ? "IEnumerable" : shape.Comparers.Contains(parameter.Ordinal) ? "comparer" : TypeKey(ElementContract(parameter))))) + ")";
                    if (fallbacks.TryGetValue(key, out var shared))
                    {
                        shared.Shape.Sequences.UnionWith(shape.Sequences);
                        shared.Shape.Comparers.UnionWith(shape.Comparers);
                        shared.Targets.Add(target);
                    }
                    else
                        fallbacks.Add(key, (new Bridge(target, new HashSet<int>(shape.Sequences), new HashSet<int>(shape.Comparers)), new List<IMethodSymbol> { target }));
                }
            }
            if (selection != null && selection.Outs.Count != 0)
            {
                var types = selection.Outs.Select((_, i) => Fresh("__OutType" + i)).ToArray();
                string constructorSelf = carrierDecl;
                string parameters = string.Join(",", types.Select((t, i) => "out " + t + " __out" + i));
                string assignments = string.Join(" ", types.Select((_, i) => "__out" + i + " = default;"));
                carrierMembers.Add(SyntaxFactory.ParseMemberDeclaration("public static " + constructorSelf + " " + selection.Scope + "<" + string.Join(",", types) + ">(" + constructorSelf + " __selected," + parameters + ") { " + assignments + " return __selected; }"));
            }
            foreach (var (shape, targets) in fallbacks.Values)
            {
                var method = shape.Target;
                // Keep metadata (result, names and defaults) of the original object-view binding.
                // The compiler still binds the union-view body against the complete original class.
                var representative = targets.FirstOrDefault(candidate => SymbolEqualityComparer.Default.Equals(candidate.OriginalDefinition, fallbackContract?.OriginalDefinition));
                // Without an original binding, a merged fallback needs one target that takes object sequences at every merged position.
                if (representative == null && targets.Count > 1 &&
                    targets.Any(target => shape.Sequences.All(position => ObjectsType(ElementContract(target.Parameters[position])))) == false)
                    continue;
                bool differ = targets.Any(candidate => candidate.ReturnsVoid != method.ReturnsVoid || TypeKey(candidate.ReturnType) != TypeKey(method.ReturnType));
                if (representative == null && differ && dynamicResult == false)
                    throw new InvalidOperationException("Overloads sharing a sequence fallback differ in result without a static contract: " + method.ToDisplayString());
                Add(representative ?? method, true, shape, representative == null ? targets : null, representative == null && differ ? (discardedResult ? "void" : "dynamic") : null);
            }
            bool tiered = bridgeMembers.Count != 0;
            string fallbackName = Fresh("__RavenObjectFallback") + TypeParameterList(origin.TypeParameters, ownerNames);
            var typeNode = (TypeDeclarationSyntax)SyntaxFactory.ParseMemberDeclaration((tiered ? "internal abstract class " : "internal static class ") + DeclarationName(origin) + (tiered ? " : " + fallbackName : "") + Constraints(origin.OriginalDefinition.TypeParameters, ownerNames) + " { }");
            typeNode = typeNode.WithMembers(SyntaxFactory.List(members));
            var proxyDeclarations = SyntaxFactory.SingletonList<MemberDeclarationSyntax>(typeNode);
            if (tiered)
            {
                var fallbackNode = (TypeDeclarationSyntax)SyntaxFactory.ParseMemberDeclaration("internal abstract class " + fallbackName + Constraints(origin.OriginalDefinition.TypeParameters, ownerNames) + " { }");
                proxyDeclarations = proxyDeclarations.Insert(0, fallbackNode.WithMembers(SyntaxFactory.List(bridgeMembers)));
            }
            if (selection != null)
            {
                var carrierNode = (TypeDeclarationSyntax)SyntaxFactory.ParseMemberDeclaration("internal readonly struct " + carrierDecl + Constraints(origin.OriginalDefinition.TypeParameters, ownerNames) + " { }");
                proxyDeclarations = proxyDeclarations.Add(carrierNode.WithMembers(SyntaxFactory.List(carrierMembers)));
            }
            for(int i=chain.Count-2;i>=0;i--)
            {
                typeNode = ((TypeDeclarationSyntax)SyntaxFactory.ParseMemberDeclaration("internal static class " + DeclarationName(chain[i]) + Constraints(chain[i].OriginalDefinition.TypeParameters, ownerNames) + " { }"))
                    .WithMembers(proxyDeclarations);
                proxyDeclarations = SyntaxFactory.SingletonList<MemberDeclarationSyntax>(typeNode);
            }
            _forwarders.Add(SyntaxFactory.NamespaceDeclaration(SyntaxFactory.ParseName(proxyNamespace)).WithMembers(proxyDeclarations));
            return site;
            void Add(IMethodSymbol m, bool bridge, Bridge shape = null, IReadOnlyCollection<IMethodSymbol> targets = null, string result = null)
            {
                var parameters = new List<string>(); var arguments = new List<string>();
                if (receiver != null) parameters.Add(Render(genericOwner ? m.ContainingType : receiver, ownerNames) + " @" + self);
                foreach (var p in m.Parameters)
                {
                    bool change = bridge && shape.Sequences.Contains(p.Ordinal);
                    bool comparer = bridge && shape.Comparers.Contains(p.Ordinal);
                    string carrier = change ? _frameworkPrefix + "System.Collections.IEnumerable" : null;
                    string type = change ? carrier + (p.IsParams ? "[]" : "") : comparer || p.Type.TypeKind == TypeKind.Dynamic ? "object" : Render(p.Type, ownerNames);
                    string declaration = (p.IsParams ? "params " : "") + type + " @" + p.Name;
                    if (p.HasExplicitDefaultValue)
                        declaration += " = " + ((change || comparer) ? "default" : DefaultLiteral(p, ownerNames));
                    else if (p.IsOptional)
                        declaration = "[" + _frameworkPrefix + "System.Runtime.InteropServices.OptionalAttribute] " + declaration;
                    parameters.Add(declaration);
                    string value = "@" + p.Name;
                    if (change)
                    {
                        string linq = _frameworkPrefix + "System.Linq.Enumerable.";
                        // A shared LINQ element fallback widens arrays but keeps scalar text out of object sequences.
                        // Other call targets retain their existing object-view conversion.
                        string Objects(string sequence) => SymbolEqualityComparer.Default.Equals(origin, _linqType)
                            ? _helper + "." + nameof(Linq.DynamicEnumerable.LinqFallbackObjects) + "(" + sequence + ")"
                            : "(" + sequence + " == null ? null : " + linq + "Cast<object>(" + sequence + "))";
                        value = p.IsParams
                            ? "(" + value + " == null ? null : " + linq + "ToArray(" + linq + "Select(" + value + ", __s => " + Objects("__s") + ")))"
                            : Objects(value);
                        // The written construction establishes the object-sequence column; keep the declaration's formal contract.
                        if ((targets ?? new[] { m }).All(t => ObjectsType(ElementContract(t.Parameters[p.Ordinal])) == false))
                            value = "(" + Render(p.Type, ownerNames) + ")(object)" + value;
                    }
                    else if (comparer) value = "(" + Render(p.Type, ownerNames) + ")" + value;
                    arguments.Add(value);
                }
                // Re-issue the written call: supplied parameters only, written names, collected params array once.
                if (bridge)
                {
                    var values = arguments; arguments = new List<string>(); var supplied = new HashSet<int>();
                    for (int i = 0; i < written.Count; i++)
                        if (ParameterIndex(m, written, i) is int k && supplied.Add(k))
                            arguments.Add((written[i].NameColon == null ? "" : "@" + written[i].NameColon.Name.Identifier.ValueText + ": ") + values[k]);
                }
                bool open = Open(m);
                string generic = open ? TypeParameterList(m.TypeParameters) : "";
                string typeArguments = m.Arity == 0 ? "" : "<" + string.Join(",", m.TypeArguments.Select(type => Render(type, ownerNames))) + ">";
                string signature = generic + "(" + string.Join(",", parameters) + ")";
                if (signatures.Add((bridge ? "fallback:" : "native:") + signature) == false)
                {
                    if (bridge) throw new InvalidOperationException("Duplicate sequence fallback signature: " + signature);
                    return;
                }
                string constraints = open ? Constraints(m.TypeParameters, ownerNames) : "";
                string target = constructor ? "new " + (selection != null ? carrierDecl : Render(m.ContainingType, ownerNames)) :
                    (receiver == null ? Render(m.ContainingType, ownerNames) : "@" + self) + "." + Identifier(m.Name) + typeArguments;
                string returnType = result ?? (constructor ? (selection != null ? carrierDecl : Render(m.ContainingType, ownerNames)) : Render(m.ReturnType, ownerNames));
                if (selection != null && bridge == false)
                {
                    int index = selection.Constructors.FindIndex(candidate => SymbolEqualityComparer.Default.Equals(candidate.OriginalDefinition,m.OriginalDefinition));
                    string carrierBody = "this = default; " + selection.Tag + " = " + (index + 1) + "; " +
                        string.Join(" ", arguments.Select((argument,i) => selection.Fields[index][i] + " = " + argument + ";"));
                    var carrierConstructor = SyntaxFactory.ParseMemberDeclaration("public " + carrierName + signature + " { " + carrierBody + " }");
                    if (carrierConstructor == null || carrierConstructor.ContainsDiagnostics) throw new InvalidOperationException("Invalid constructor carrier declaration: " + signature);
                    carrierMembers.Add(carrierConstructor.WithAdditionalAnnotations(new SyntaxAnnotation("CarrierConstructor", Definition(m))));
                }
                string body = (constructor || (m.ReturnsVoid && result == null || result == "void") == false ? "return " : "") + target + "(" + string.Join(",",arguments) + ");";
                var member = SyntaxFactory.ParseMemberDeclaration("public static " + returnType + " " + methodName + signature + constraints + " { " + body + " }");
                if (member == null || member.ContainsDiagnostics) throw new InvalidOperationException("Invalid forwarding declaration: " + signature);
                var targetCall = member.DescendantNodes().OfType<ExpressionSyntax>().Single(n => constructor ? n is ObjectCreationExpressionSyntax : n is InvocationExpressionSyntax call && call.Expression.ToString() == target);
                member = member.ReplaceNode(targetCall, ExpectTarget(targetCall, m, targets));
                (bridge ? bridgeMembers : members).Add(member);
            }
        }
        private readonly HashSet<string> _sequenceArguments = new();
        private ExpressionSyntax ExpectSequenceArgument(ExpressionSyntax argument)
        {
            string id = Fresh("__sequenceArgument");
            _sequenceArguments.Add(id);
            return argument.WithAdditionalAnnotations(new SyntaxAnnotation("SequenceAdapterArgument", id));
        }
        private string _discardTarget;
        private string DiscardTarget()
        {
            if (_discardTarget != null) return _discardTarget;
            string name = Fresh("__RavenIgnoredValue");
            _discardTarget = "global::" + name + ".Value.Ignore";
            _forwarders.Add(CSharpSyntaxTree.ParseText("namespace " + name + " { internal static class Value { public static void Ignore<T>(T value) { } } }").GetCompilationUnitRoot().Members.Single());
            return _discardTarget;
        }
        private readonly Dictionary<string,(string[] Definitions, bool SourceAssembly, AssemblyIdentity Assembly, string Construction)> _targets = new();
        private SyntaxNode ExpectTarget(SyntaxNode node, IMethodSymbol method, IReadOnlyCollection<IMethodSymbol> targets = null)
        {
            string id = Fresh("__target");
            _targets.Add(id,((targets ?? new[] { method }).Select(target => Definition(target)).Distinct().ToArray(),SymbolEqualityComparer.Default.Equals(method.ContainingAssembly,_model.Compilation.Assembly),method.ContainingAssembly.Identity,Construction(method)));
            return node.WithAdditionalAnnotations(new SyntaxAnnotation("OriginalCallTarget",id));
        }
        private string Construction(IMethodSymbol method) => TypeKey(method.ContainingType) + ";" + string.Join(",",method.TypeArguments.Select(TypeKey));
        // Read target definitions from bound symbols: index sources may shadow framework type names.
        private string Definition(IMethodSymbol method)
        {
            method = method.OriginalDefinition;
            return DocumentationCommentId.CreateDeclarationId(method) + "|" + TypeKey(method.ContainingType) + "(" +
                string.Join(",", method.Parameters.Select(p => p.RefKind + " " + TypeKey(p.Type))) + ")" + TypeKey(method.ReturnType);
        }
        private static int OwnerParameterOffset(INamedTypeSymbol type)
        {
            int offset = 0;
            for (var owner = type?.ContainingType; owner != null; owner = owner.ContainingType)
                offset += owner.Arity;
            return offset;
        }
        private string TypeKey(ITypeSymbol type) => type switch
        {
            ITypeParameterSymbol parameter => parameter.TypeParameterKind == TypeParameterKind.Method ? "!!" + parameter.Ordinal : "!" + (OwnerParameterOffset(parameter.DeclaringType) + parameter.Ordinal),
            IArrayTypeSymbol array => TypeKey(array.ElementType) + "[" + array.Rank + "]",
            IDynamicTypeSymbol => TypeKey(_model.Compilation.GetSpecialType(SpecialType.System_Object)),
            INamedTypeSymbol named => (named.Locations.Any(location => location.IsInSource) ? "source:" : named.ContainingAssembly.Identity + ":") + DocumentationCommentId.CreateDeclarationId(named.OriginalDefinition) + "<" + string.Join(",",named.TypeArguments.Select(TypeKey)) + ">" + (named.ContainingType == null ? "" : TypeKey(named.ContainingType)),
            _ => type.ToDisplayString(Types)
        };
        internal void VerifyTargets(SemanticModel finalModel)
        {
            var sequenceArguments = finalModel.SyntaxTree.GetRoot().GetAnnotatedNodes("SequenceAdapterArgument").ToArray();
            var sequenceIds = sequenceArguments.SelectMany(node => node.GetAnnotations("SequenceAdapterArgument")).Select(annotation => annotation.Data).ToHashSet();
            var enumerable = finalModel.Compilation.GetSpecialType(SpecialType.System_Collections_IEnumerable);
            if (sequenceIds.SetEquals(_sequenceArguments) == false || sequenceArguments.Any(node =>
                finalModel.GetTypeInfo(node).Type is not { } type || type.TypeKind != TypeKind.Dynamic &&
                finalModel.Compilation.ClassifyCommonConversion(type, enumerable).IsImplicit == false))
                throw new InvalidOperationException("A sequence argument lost its IEnumerable conversion.");
            var nodes = finalModel.SyntaxTree.GetRoot().GetAnnotatedNodes("OriginalCallTarget").ToArray();
            var observed = nodes.SelectMany(node => node.GetAnnotations("OriginalCallTarget")).Select(annotation => annotation.Data).ToHashSet();
            // Caller-initializer copies may repeat an ID; every copy is verified, and no expected target may disappear.
            if (observed.SetEquals(_targets.Keys) == false) throw new InvalidOperationException("A generated call lost its original target identity.");
            foreach (var node in nodes)
            {
                var expected = _targets[node.GetAnnotations("OriginalCallTarget").Single().Data];
                if (finalModel.GetSymbolInfo(node).Symbol is IMethodSymbol { MethodKind: MethodKind.Constructor } created &&
                    created.OriginalDefinition.DeclaringSyntaxReferences is [var declaration] && declaration.SyntaxTree == finalModel.SyntaxTree &&
                    declaration.GetSyntax().GetAnnotations("CarrierConstructor").SingleOrDefault() is { } carrier)
                {
                    if (expected.Definitions.Contains(carrier.Data) == false)
                        throw new InvalidOperationException("A constructor carrier changed the original target: " + string.Join(" or ", expected.Definitions) + ". Actual: " + carrier.Data);
                    continue;
                }
                var actual = finalModel.GetSymbolInfo(node).Symbol as IMethodSymbol;
                if (actual?.ReducedFrom != null)
                    actual = actual.GetConstructedReducedFrom();
                if (actual == null || expected.Definitions.Contains(Definition(actual)) == false ||
                    (expected.SourceAssembly ? SymbolEqualityComparer.Default.Equals(actual.ContainingAssembly, finalModel.Compilation.Assembly) : actual.ContainingAssembly.Identity.Equals(expected.Assembly)) == false ||
                    Construction(actual) != expected.Construction)
                    throw new InvalidOperationException("A call adapter changed the original target: " + string.Join(" or ", expected.Definitions) + ". Actual: " + finalModel.GetSymbolInfo(node).Symbol?.ToDisplayString());
            }
        }
        internal SyntaxNode Rewrite(SyntaxNode original, SyntaxNode visited) => _rewrites[original](visited);
        internal SyntaxNode AddForwarders(SyntaxNode root)
        {
            return ((CompilationUnitSyntax)root).WithMembers(((CompilationUnitSyntax)root).Members.AddRange(_forwarders));
        }
    }
}
