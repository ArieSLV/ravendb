using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;
using DynamicEnumerable = Raven.Server.Documents.Indexes.Static.Linq.DynamicEnumerable;
using static Raven.Server.Documents.Indexes.Static.Roslyn.Rewriters.RavenLinqOptimizer;

namespace Raven.Server.Documents.Indexes.Static.Roslyn
{
    // Decode generated intent, bind released calls, adapt sequence boundaries, then select Range sources.
    internal static class GeneratedSourceSelector
    {
        internal const string GeneratedDelegate = "RavenGeneratedDelegate";
        private const string GeneratedNullKey = "RavenGeneratedOrderingNullKey";
        internal const string GeneratedQuerySource = "RavenGeneratedQuerySource";
        private const string ObjectKeyConversion = "RavenOrderingObjectKeyConversion";
        internal const string SequenceOperandBinding = "RavenSequenceOperandBinding";
        internal const string NativeResult = "RavenNativeSequence";
        internal const string LoweredEdge = "RavenLoweredEdge";
        internal const string LoweredSlot = "RavenLoweredSlot";
        private static readonly string HelperTypeName = typeof(DynamicEnumerable).FullName;
        private static readonly string[] RangeSourceChoice = ["DynamicEnumerable", "RangeSource", "Instance", "ChooseRangeSource"];
        internal static string QualifyDynamicEnumerable(string alias) => alias + "::" + HelperTypeName;

        internal static string FrameworkPrefix(string helper) => helper[..(helper.IndexOf("::", StringComparison.Ordinal) + 2)];
        internal static string QuerySourceType(string helper) => FrameworkPrefix(helper) + "System.Collections.Generic.IEnumerable<dynamic>";

        // Single forward pass: later call-local forwarders may legitimately contain alias-qualified Func types.
        internal static bool TrySelect(SyntaxNode unit, IReadOnlyCollection<SyntaxTree> additional,
            IEnumerable<MetadataReference> references, string helperName, out SyntaxNode selected)
        {
            var tree = CSharpSyntaxTree.ParseText(unit.ToFullString());
            var root = DecodeGeneratedMarkers(tree.GetRoot(), helperName, out bool changed);
            if (root.DescendantNodes().OfType<InvocationExpressionSyntax>().Any() == false)
            {
                selected = changed ? root : unit;
                return changed;
            }
            tree = (CSharpSyntaxTree)tree.WithRootAndOptions(root, tree.Options);
            root = tree.GetRoot();
            var sources = additional.ToList();
            CSharpCompilation Build(SyntaxTree main, IEnumerable<SyntaxTree> extras) => CreateCompilation(main, extras, references);
            root = ApplyReleasedOwnership(tree, sources, references, helperName, ref changed);
            tree = (CSharpSyntaxTree)tree.WithRootAndOptions(root, tree.Options);
            root = tree.GetRoot();
            bool sourceChoices = root.DescendantTokens().Any(token => token.IsKind(SyntaxKind.IdentifierToken) &&
                token.ValueText is "DistinctFromEnumerable" or "DistinctFromEnumerableComparerFirst" or "ChooseRangeSource");
            int edge = 0;
            root = root.ReplaceNodes(root.DescendantNodes().Where(node => node is ArgumentSyntax ||
                    node is MemberAccessExpressionSyntax { Parent: InvocationExpressionSyntax call } access && call.Expression == access),
                (_, visited) => visited.WithAdditionalAnnotations(new SyntaxAnnotation(LoweredEdge, (edge++).ToString())));
            int slot = 0;
            // Values retain their position within the annotated parent when their producer is lowered.
            root = root.ReplaceNodes(root.DescendantNodes().Where(node => node.ChildNodes().Any(child => child is ExpressionSyntax)),
                (_, visited) => visited.WithAdditionalAnnotations(new SyntaxAnnotation(LoweredSlot, (slot++).ToString())));
            tree = (CSharpSyntaxTree)tree.WithRootAndOptions(root, tree.Options);
            root = tree.GetRoot();
            var compilation = Build(tree, sources);
            var model = compilation.GetSemanticModel(tree);
            var linq = LinqEnumerable(compilation);
            var helper = HelperType(compilation);
            var receiver = SyntaxFactory.ParseExpression(helperName);
            bool OwnHelper(SemanticModel semantic, InvocationExpressionSyntax call, string name) =>
                call.Expression is MemberAccessExpressionSyntax access && access.Name.Identifier.ValueText == name &&
                access.Expression.IsEquivalentTo(receiver) &&
                SymbolEqualityComparer.Default.Equals(semantic.GetSymbolInfo(access.Expression).Symbol, helper);

            var producers = new HashSet<ExpressionSyntax>();
            foreach (var call in root.DescendantNodes().OfType<InvocationExpressionSyntax>())
                if (OwnHelper(model, call, "DistinctFromEnumerable") || OwnHelper(model, call, "DistinctFromEnumerableComparerFirst") || call.HasAnnotations(NativeResult))
                    producers.Add(call);
            var identifiers = root.DescendantTokens().Concat(sources.SelectMany(source => source.GetRoot().DescendantTokens()))
                .Where(token => token.IsKind(SyntaxKind.IdentifierToken)).Select(token => token.ValueText).ToHashSet();
            string helperNamespace = "__RavenDistinct";
            while (identifiers.Add(helperNamespace) == false) helperNamespace += "_";
            // Real overloads bind in the generated index assembly, without an owned-call classification loop.
            string framework = FrameworkPrefix(helperName);
            var helperMembers = CSharpSyntaxTree.ParseText($$"""
                namespace {{helperNamespace}}
                {
                    internal class Source
                    {
                        public static {{framework}}System.Collections.Generic.IEnumerable<T> H<T>(({{framework}}System.Collections.Generic.IEnumerable<T> Source, {{framework}}System.Collections.Generic.IEqualityComparer<T> Comparer) a) => {{framework}}System.Linq.Enumerable.Distinct(a.Source, a.Comparer);
                        public static dynamic H((object Source, object Comparer) a) => {{framework}}System.Linq.Enumerable.Distinct((dynamic)a.Source, (dynamic)a.Comparer);
                        public static {{framework}}System.Collections.Generic.IEnumerable<T> R<T>(({{framework}}System.Collections.Generic.IEqualityComparer<T> Comparer, {{framework}}System.Collections.Generic.IEnumerable<T> Source) a) => {{framework}}System.Linq.Enumerable.Distinct(a.Source, a.Comparer);
                        public static dynamic R((object Comparer, object Source) a) => {{framework}}System.Linq.Enumerable.Distinct((dynamic)a.Source, (dynamic)a.Comparer);
                    }
                    internal class ByComparer : Source
                    {
                        public static {{framework}}System.Collections.Generic.IEnumerable<T> H<T>((object Source, {{framework}}System.Collections.Generic.IEqualityComparer<T> Comparer) a) => {{framework}}System.Linq.Enumerable.Distinct(typeof(T) == typeof(object) ? ({{framework}}System.Collections.Generic.IEnumerable<T>)(object){{helperName}}.BoundaryObjects(a.Source) : ({{framework}}System.Collections.Generic.IEnumerable<T>)a.Source, a.Comparer);
                        public static {{framework}}System.Collections.Generic.IEnumerable<T> R<T>(({{framework}}System.Collections.Generic.IEqualityComparer<T> Comparer, object Source) a) => H((a.Source, a.Comparer));
                    }
                }
                """).GetCompilationUnitRoot().Members;
            var helperTree = CSharpSyntaxTree.Create(SyntaxFactory.CompilationUnit().WithExterns(((CompilationUnitSyntax)root).Externs).WithMembers(helperMembers));
            SyntaxNode Route(SyntaxNode original, SyntaxNode visited)
            {
                var originalCall = (InvocationExpressionSyntax)original;
                if (originalCall.HasAnnotations(NativeResult)) return visited;
                var sourceType = model.GetTypeInfo(((TupleExpressionSyntax)originalCall.ArgumentList.Arguments.Single().Expression).Arguments[
                    ((MemberAccessExpressionSyntax)originalCall.Expression).Name.Identifier.ValueText.EndsWith("ComparerFirst") ? 1 : 0].Expression).Type;
                var objectSequence = compilation.GetSpecialType(SpecialType.System_Collections_Generic_IEnumerable_T).Construct(compilation.GetSpecialType(SpecialType.System_Object));
                bool objectContract = model.GetSymbolInfo(originalCall).Symbol is IMethodSymbol { Arity: 0 } &&
                    sourceType is { TypeKind: not TypeKind.Dynamic } && compilation.ClassifyCommonConversion(sourceType, objectSequence).IsImplicit == false;
                var call = (InvocationExpressionSyntax)visited;
                var name = ((MemberAccessExpressionSyntax)call.Expression).Name;
                bool reversed = name.Identifier.ValueText.EndsWith("ComparerFirst");
                var tuple = (TupleExpressionSyntax)call.ArgumentList.Arguments.Single().Expression;
                name = name.WithIdentifier(SyntaxFactory.Identifier(reversed ? "R" : "H"));
                ExpressionSyntax routed = SyntaxFactory.InvocationExpression(SyntaxFactory.MemberAccessExpression(SyntaxKind.SimpleMemberAccessExpression,
                        SyntaxFactory.ParseExpression("global::" + helperNamespace + ".ByComparer"), name),
                        SyntaxFactory.ArgumentList(SyntaxFactory.SingletonSeparatedList(SyntaxFactory.Argument(tuple))))
                    .WithTriviaFrom(original).WithAdditionalAnnotations(new SyntaxAnnotation(NativeResult));
                return objectContract ? Objects(routed, helperName).WithAdditionalAnnotations(new SyntaxAnnotation(NativeResult)) : routed;
            }
            var loweredTree = (CSharpSyntaxTree)tree.WithRootAndOptions(root.ReplaceNodes(producers, Route), tree.Options);
            var loweredModel = Build(loweredTree, sources.Append(helperTree)).GetSemanticModel(loweredTree);
            var edges = loweredTree.GetRoot().GetAnnotatedNodes(LoweredEdge).ToDictionary(node => node.GetAnnotations(LoweredEdge).Single().Data,
                node => loweredModel.GetTypeInfo(node is ArgumentSyntax argument ? argument.Expression : ((MemberAccessExpressionSyntax)node).Expression).Type);
            ITypeSymbol Lowered(ExpressionSyntax argument) =>
                argument.Parent?.GetAnnotations(LoweredEdge).SingleOrDefault() is { } id && edges.TryGetValue(id.Data, out var type) ? type : null;
            var slots = loweredTree.GetRoot().GetAnnotatedNodes(LoweredSlot).ToDictionary(node => node.GetAnnotations(LoweredSlot).Single().Data);
            TypeInfo LoweredValue(ExpressionSyntax value) =>
                value.Parent?.GetAnnotations(LoweredSlot).SingleOrDefault() is { } id && slots.TryGetValue(id.Data, out var parent) &&
                parent.ChildNodes().ElementAtOrDefault(value.Parent.ChildNodes().TakeWhile(child => child != value).Count()) is ExpressionSyntax lowered
                    ? loweredModel.GetTypeInfo(lowered) : default;
            var calls = new CallBindings(root, model, producers, helperName, helper, linq, Lowered, LoweredValue, additional);
            if (sourceChoices == false && calls.Nodes.Any() == false)
            {
                selected = changed ? root : unit;
                return changed;
            }
            root = root.ReplaceNodes(producers.Concat(calls.Nodes).Distinct(), (original, visited) =>
                original is ExpressionSyntax expression && producers.Contains(expression) ? Route(original, visited) : calls.Rewrite(original, visited));
            root = calls.AddForwarders(root);
            root = ((CompilationUnitSyntax)root).WithMembers(((CompilationUnitSyntax)root).Members.AddRange(helperMembers));
            tree = (CSharpSyntaxTree)tree.WithRootAndOptions(root, tree.Options);
            compilation = Build(tree, sources);
            model = compilation.GetSemanticModel(tree);
            linq = LinqEnumerable(compilation);
            helper = HelperType(compilation);
            root = tree.GetRoot();
            var boundaries = root.DescendantNodes().OfType<InvocationExpressionSyntax>().Where(call =>
                IsRangeSourceChoice(call) && IsHelperCall(model, call, helper, helper.GetTypeMembers("RangeSource").First())).ToArray();
            var output = root.ReplaceNodes(boundaries, (original, visited) =>
                SelectRangeSource(visited, SelectsObjectElements(model, original)));
            if (ReferenceEquals(output, root)) calls.VerifyTargets(model);
            else
            {
                var finalTree = (CSharpSyntaxTree)tree.WithRootAndOptions(output, tree.Options);
                calls.VerifyTargets(Build(finalTree, sources).GetSemanticModel(finalTree));
            }
            selected = output;
            return true;
        }

        private static SyntaxNode DecodeGeneratedMarkers(SyntaxNode root, string helper, out bool changed)
        {
            var alias = FrameworkPrefix(helper)[..^2];
            var nullMarker = FrameworkPrefix(helper) + typeof(DynamicNullObject).FullName;
            var querySource = SyntaxFactory.ParseTypeName(QuerySourceType(helper));
            bool IsMarker(SyntaxNode node) => IsGeneratedDelegate(node, alias) || IsGeneratedNull(node, nullMarker) ||
                                              node is CastExpressionSyntax cast && cast.Type.IsEquivalentTo(querySource);
            var markers = root.DescendantNodes().Where(IsMarker).ToArray();
            changed = markers.Length != 0;
            root = root.ReplaceNodes(markers, (_, visited) =>
            {
                if (visited is not CastExpressionSyntax cast)
                    return Rewriters.NullRewriter.Null.WithTriviaFrom(visited).WithAdditionalAnnotations(new SyntaxAnnotation(GeneratedNullKey));

                var name = ((QualifiedNameSyntax)cast.Type).Right;
                // Restore the original unqualified type before binding. Only Raven can have emitted the reserved alias.
                return cast.WithType(name).WithAdditionalAnnotations(new SyntaxAnnotation(name.Identifier.ValueText == "IEnumerable" ? GeneratedQuerySource : GeneratedDelegate));
            });
            Debug.Assert(root.DescendantNodes().Any(IsMarker) == false);
            return root;
        }

        private static SyntaxNode ApplyReleasedOwnership(SyntaxTree tree, IEnumerable<SyntaxTree> sources,
            IEnumerable<MetadataReference> references, string helperName, ref bool changed)
        {
            var root = tree.GetRoot();
            var invocations = root.DescendantNodes().OfType<InvocationExpressionSyntax>().ToList();
            var candidates = invocations.Where(call => ReleasedLinqCall(call, helperName)).ToList();
            var boundaries = invocations.Where(call => call.Expression.ToString() == "Enumerable.Distinct" && IsBoundaryOperand(call, helperName)).ToList();
            var ranges = invocations.Where(call => TryGetRangeSource(call, out _)).ToHashSet();
            var ordering = invocations.Where(call => call.Expression is MemberAccessExpressionSyntax { Name: IdentifierNameSyntax { Identifier.ValueText: "OrderBy" or "OrderByDescending" or "ThenBy" or "ThenByDescending" } } &&
                HasArrayOrderingSource(call, out _)).ToHashSet();
            if (candidates.Count != 0 || ranges.Count != 0 || ordering.Count != 0 || boundaries.Count != 0)
            {
                var releasedCompilation = CreateCompilation(tree, sources, references);
                var released = releasedCompilation.GetSemanticModel(tree);
                var releasedLinq = LinqEnumerable(releasedCompilation);
                bool IsLinq(InvocationExpressionSyntax call) => SymbolEqualityComparer.Default.Equals(
                    released.GetSymbolInfo(((MemberAccessExpressionSyntax)call.Expression).Expression).Symbol, releasedLinq);
                // A customer call keeps its released explicit conversion at the caller.
                var conversions = boundaries.Where(call => IsLinq(call) == false)
                    .Select(call => call.Ancestors().OfType<InvocationExpressionSyntax>().First()).ToHashSet();
                var owned = candidates.Where(call => IsLinq(call) && CallBindings.WrittenClrMismatch(released, call) == false).ToHashSet();
                owned.UnionWith(ranges.Where(call => SymbolEqualityComparer.Default.Equals(
                    released.GetSymbolInfo(RangeReceiver(call)).Symbol, releasedLinq)));
                owned.UnionWith(ordering.Where(call => OwnsOrdering(released, call, releasedLinq, ordering)));
                var callerArguments = CallBindings.CallerArguments(released, owned.Concat<SyntaxNode>(conversions).Concat(boundaries), helperName);
                int rewrittenOwned = owned.Count;
                // Resolve result-preserving conversions through Roslyn, including aliases and nullable object.
                var objectConversions = root.GetAnnotatedNodes(GeneratedNullKey)
                    .SelectMany(key => key.Ancestors().TakeWhile(node => node is ExpressionSyntax)).Distinct()
                    .Where(node => (node is CastExpressionSyntax cast ? cast.Type : node.IsKind(SyntaxKind.AsExpression) ? ((BinaryExpressionSyntax)node).Right as TypeSyntax : null) is { } target &&
                        released.GetTypeInfo(target).Type is { SpecialType: SpecialType.System_Object } or { TypeKind: TypeKind.Dynamic })
                    .ToHashSet();
                // Preserve how C# converts authored object and dynamic operands before lowering can change a conditional's type.
                var sequenceOperands = root.DescendantNodes().OfType<ExpressionSyntax>()
                    .Select(value => (Value: value, Info: released.GetTypeInfo(value)))
                    .Where(operand => CallBindings.ObjectElement(operand.Info.Type) &&
                        (IsObjects(operand.Info.ConvertedType) || operand.Value.Parent is CastExpressionSyntax cast && cast.Expression == operand.Value &&
                            IsObjects(released.GetTypeInfo(cast.Type).Type)))
                    .ToDictionary(operand => (SyntaxNode)operand.Value,
                        operand => new SyntaxAnnotation(SequenceOperandBinding, operand.Info.Type.TypeKind == TypeKind.Dynamic ? "dynamic" : "object"));
                var rewrites = owned.Concat<SyntaxNode>(conversions).Concat(callerArguments.Keys).Concat(objectConversions).ToHashSet();
                root = root.ReplaceNodes(rewrites.Concat(sequenceOperands.Keys).Distinct(), (original, visited) =>
                {
                    if (rewrites.Contains(original))
                        visited = Rewrite(original, visited);
                    return sequenceOperands.TryGetValue(original, out var binding) ? visited.WithAdditionalAnnotations(binding) : visited;
                });
                SyntaxNode Rewrite(SyntaxNode original, SyntaxNode visited)
                {
                    if (objectConversions.Contains(original)) return visited.WithAdditionalAnnotations(new SyntaxAnnotation(ObjectKeyConversion));
                    if (callerArguments.TryGetValue(original, out var preserve)) return preserve(visited);
                    var originalCall = (InvocationExpressionSyntax)original;
                    var visitedCall = (InvocationExpressionSyntax)visited;
                    if (conversions.Contains(originalCall))
                        return SyntaxFactory.ParenthesizedExpression(SyntaxFactory.CastExpression(
                            SyntaxFactory.ParseTypeName(FrameworkPrefix(helperName) + "System.Collections.Generic.IEnumerable<dynamic>"),
                            ((CastExpressionSyntax)visitedCall.ArgumentList.Arguments[0].Expression).Expression)).WithTriviaFrom(original);
                    // A native call keeps its callee when its binding survives the rewritten arguments; its result remains a sequence producer.
                    if (originalCall.Expression is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "Distinct" } &&
                        released.GetOperation(originalCall) is IInvocationOperation { TargetMethod: var native } &&
                        SymbolEqualityComparer.Default.Equals(native.ReturnType, released.GetSpeculativeTypeInfo(originalCall.SpanStart,
                            visitedCall, SpeculativeBindingOption.BindAsExpression).Type) &&
                        SymbolEqualityComparer.Default.Equals(native, released.GetSpeculativeSymbolInfo(originalCall.SpanStart,
                            visitedCall, SpeculativeBindingOption.BindAsExpression).Symbol))
                    {
                        rewrittenOwned--;
                        return visitedCall.WithAdditionalAnnotations(new SyntaxAnnotation(NativeResult));
                    }
                    return ordering.Contains(originalCall)
                        ? UpgradeOrdering(originalCall, visitedCall, helperName, released.GetSymbolInfo(originalCall).Symbol is IMethodSymbol)
                        : ranges.Contains(originalCall)
                        ? RangeCarrier(originalCall, visitedCall, helperName)
                        : LowerLinqCall(visitedCall, helperName);
                }
                Debug.Assert(root.GetAnnotatedNodes(NativeResult).Count() == owned.Count - rewrittenOwned);
                changed |= rewrittenOwned != 0 || conversions.Count != 0 || callerArguments.Count != 0;
            }
            return root;
        }

        private static CSharpCompilation CreateCompilation(SyntaxTree main, IEnumerable<SyntaxTree> additional, IEnumerable<MetadataReference> references) =>
            CSharpCompilation.Create("RavenIndexSourceBinding", additional.Append(main), references, new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        private static INamedTypeSymbol LinqEnumerable(Compilation compilation) => compilation.SourceModule.ReferencedAssemblySymbols.First(assembly =>
            assembly.Identity.Equals(AssemblyIdentity.FromAssemblyDefinition(typeof(Enumerable).Assembly))).GetTypeByMetadataName("System.Linq.Enumerable");

        private static INamedTypeSymbol HelperType(Compilation compilation) => compilation.SourceModule.ReferencedAssemblySymbols.First(assembly =>
            assembly.Identity.Equals(AssemblyIdentity.FromAssemblyDefinition(typeof(DynamicEnumerable).Assembly))).GetTypeByMetadataName(HelperTypeName);

        internal static bool UsesDefaultOrderingArguments(InvocationExpressionSyntax invocation)
        {
            if (invocation.Expression is not MemberAccessExpressionSyntax member)
                return false;

            var isStaticEnumerable = member.Expression is IdentifierNameSyntax { Identifier.ValueText: "Enumerable" };
            return invocation.ArgumentList.Arguments.Count == (isStaticEnumerable ? 2 : 1);
        }

        internal static bool HasArrayOrderingSource(InvocationExpressionSyntax invocation, out bool stringArray)
        {
            stringArray = false;
            if (invocation.Expression is not MemberAccessExpressionSyntax { Name: IdentifierNameSyntax } member)
                return false;

            var source = member.Expression;
            if (source is IdentifierNameSyntax { Identifier.ValueText: "Enumerable" })
            {
                if (invocation.ArgumentList.Arguments.Count == 0)
                    return false;

                source = invocation.ArgumentList.Arguments[0].Expression;
            }

            source = StripExpressionParenthesis(source);

            if (source is ArrayCreationExpressionSyntax { Type: { ElementType: PredefinedTypeSyntax elementType, RankSpecifiers: [{ Sizes.Count: 1 }] } })
            {
                stringArray = elementType.Keyword.IsKind(SyntaxKind.StringKeyword);
                return elementType.Keyword.IsKind(SyntaxKind.ObjectKeyword) == false;
            }

            if (source is ImplicitArrayCreationExpressionSyntax array)
            {
                stringArray = true;
                foreach (var expression in array.Initializer.Expressions)
                {
                    var value = expression;
                    while (value is not LiteralExpressionSyntax)
                    {
                        if (value is ParenthesizedExpressionSyntax parenthesizedValue)
                            value = parenthesizedValue.Expression;
                        else if (value is PrefixUnaryExpressionSyntax unary && unary.Kind() is
                                 SyntaxKind.UnaryPlusExpression or SyntaxKind.UnaryMinusExpression or SyntaxKind.BitwiseNotExpression or SyntaxKind.LogicalNotExpression)
                            value = unary.Operand;
                        else
                            return false;
                    }

                    stringArray &= value.IsKind(SyntaxKind.StringLiteralExpression) || value.IsKind(SyntaxKind.NullLiteralExpression);
                    if (value.IsKind(SyntaxKind.DefaultLiteralExpression))
                        return false;
                }

                return true;
            }

            if (source is InvocationExpressionSyntax
                {
                    Expression: MemberAccessExpressionSyntax
                    {
                        Name.Identifier.ValueText:
                        "OrderBy" or
                        "OrderByDescending" or
                        "ThenBy" or
                        "ThenByDescending"
                    }
                } previous)
            {
                foreach (var argument in previous.ArgumentList.Arguments)
                {
                    if (argument.Expression is LambdaExpressionSyntax || argument.Expression is CastExpressionSyntax cast && cast.HasAnnotations(GeneratedDelegate))
                        return HasArrayOrderingSource(previous, out stringArray);
                }
            }

            return false;
        }

        private static bool IsGeneratedDelegate(SyntaxNode node, string aliasName) =>
            node is CastExpressionSyntax
            {
                Type: QualifiedNameSyntax
                {
                    Left: AliasQualifiedNameSyntax { Alias: var alias, Name: IdentifierNameSyntax { Identifier.ValueText: "System" } },
                    Right: GenericNameSyntax { Identifier.ValueText: "Func" }
                }
            } && alias.Identifier.ValueText == aliasName;

        private static bool IsGeneratedNull(SyntaxNode node, string nullMarker) =>
            node is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "ExplicitNull" } member &&
            member.Expression.ToString() == nullMarker;

        private static bool OwnsOrdering(SemanticModel model, InvocationExpressionSyntax call, INamedTypeSymbol linq, ISet<InvocationExpressionSyntax> ordering)
        {
            var member = (MemberAccessExpressionSyntax)call.Expression;
            bool isStatic = member.Expression is IdentifierNameSyntax { Identifier.ValueText: "Enumerable" };
            if (isStatic)
            {
                if (SymbolEqualityComparer.Default.Equals(model.GetSymbolInfo(member.Expression).Symbol, linq) == false) return false;
            }
            else
            {
                var target = model.GetSymbolInfo(call);
                if (target.CandidateReason == CandidateReason.LateBound || target.Symbol is IMethodSymbol method &&
                    SymbolEqualityComparer.Default.Equals(method.ContainingType, linq) == false) return false;
            }
            // An opaque customer operator ends the typed-array chain, even when the next link belongs to LINQ.
            var source = StripExpressionParenthesis(isStatic ? call.ArgumentList.Arguments[0].Expression : member.Expression);
            return source is not InvocationExpressionSyntax previous || ordering.Contains(previous) && OwnsOrdering(model, previous, linq, ordering);
        }

        internal static LambdaExpressionSyntax WithOrderingKeys(LambdaExpressionSyntax lambda, Func<ExpressionSyntax, ExpressionSyntax> key) =>
            lambda.ExpressionBody is { } body
                ? lambda.WithExpressionBody(key(body))
                : lambda.ReplaceNodes(lambda.Block.DescendantNodes(node => node is not (AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax))
                    .OfType<ReturnStatementSyntax>().Select(returned => returned.Expression).Where(expression => expression != null), (original, _) => key(original));

        // Marking enters casts and 'as'; restoring enters only annotated object-key conversions.
        // Typed conversions keep the null marker, which converts to null/default. Neither walk enters method arguments or conditions.
        internal static ExpressionSyntax RewriteOrderingKeyValues(ExpressionSyntax expression, Func<ExpressionSyntax, ExpressionSyntax> leaf, Func<ExpressionSyntax, bool> keepsValue)
        {
            if (leaf(expression) is { } replaced)
                return replaced;

            return expression switch
            {
                ConditionalExpressionSyntax conditional => conditional
                    .WithWhenTrue(RewriteOrderingKeyValues(conditional.WhenTrue, leaf, keepsValue))
                    .WithWhenFalse(RewriteOrderingKeyValues(conditional.WhenFalse, leaf, keepsValue)),
                ParenthesizedExpressionSyntax parenthesized => parenthesized.WithExpression(RewriteOrderingKeyValues(parenthesized.Expression, leaf, keepsValue)),
                CheckedExpressionSyntax checkedExpression => checkedExpression.WithExpression(RewriteOrderingKeyValues(checkedExpression.Expression, leaf, keepsValue)),
                PostfixUnaryExpressionSyntax suppression when suppression.IsKind(SyntaxKind.SuppressNullableWarningExpression) => suppression.WithOperand(RewriteOrderingKeyValues(suppression.Operand, leaf, keepsValue)),
                CastExpressionSyntax cast when keepsValue(cast) => cast.WithExpression(RewriteOrderingKeyValues(cast.Expression, leaf, keepsValue)),
                BinaryExpressionSyntax asExpression when asExpression.IsKind(SyntaxKind.AsExpression) && keepsValue(asExpression) => asExpression.WithLeft(RewriteOrderingKeyValues(asExpression.Left, leaf, keepsValue)),
                _ => expression
            };
        }

        private static InvocationExpressionSyntax UpgradeOrdering(InvocationExpressionSyntax original, InvocationExpressionSyntax visited, string helper, bool releasedBinding)
        {
            HasArrayOrderingSource(original, out bool stringArray);
            // A released call that bound keeps its dynamic selector; omitted comparers also cover newly typed chains.
            bool dynamicSelector = (releasedBinding || UsesDefaultOrderingArguments(original)) &&
                original.ArgumentList.Arguments.Any(argument => argument.Expression.HasAnnotations(GeneratedDelegate));
            var arguments = visited.ArgumentList.Arguments;
            for (int index = 0; index < arguments.Count; index++)
            {
                var expression = arguments[index].Expression;
                var generated = expression is CastExpressionSyntax cast && cast.HasAnnotations(GeneratedDelegate);
                var lambda = generated ? StripExpressionParenthesis(((CastExpressionSyntax)expression).Expression) as LambdaExpressionSyntax : expression as LambdaExpressionSyntax;
                if (lambda == null) continue;
                bool keepsCast = generated && stringArray && dynamicSelector;
                if (keepsCast == false)
                    lambda = WithOrderingKeys(lambda, RestoreClrNullOrderingKey);
                expression = keepsCast
                    ? ((CastExpressionSyntax)expression).WithExpression(SyntaxFactory.ParenthesizedExpression(lambda))
                    : lambda.WithTriviaFrom(expression);
                arguments = arguments.Replace(arguments[index], arguments[index].WithExpression(expression));
            }
            if (stringArray == false) return visited.WithArgumentList(visited.ArgumentList.WithArguments(arguments));
            var member = (MemberAccessExpressionSyntax)visited.Expression;
            if (member.Expression is not IdentifierNameSyntax { Identifier.ValueText: "Enumerable" })
                arguments = arguments.Insert(0, SyntaxFactory.Argument(member.Expression));
            SimpleNameSyntax name = SyntaxFactory.IdentifierName(member.Name.Identifier.ValueText + "WithDefaultComparer");
            if (dynamicSelector)
                name = SyntaxFactory.GenericName(name.Identifier).WithTypeArgumentList(SyntaxFactory.TypeArgumentList(SyntaxFactory.SeparatedList<TypeSyntax>(
                    new TypeSyntax[] { SyntaxFactory.PredefinedType(SyntaxFactory.Token(SyntaxKind.StringKeyword)), SyntaxFactory.PredefinedType(SyntaxFactory.Token(SyntaxKind.ObjectKeyword)) })));
            return visited.WithExpression(SyntaxFactory.MemberAccessExpression(SyntaxKind.SimpleMemberAccessExpression, SyntaxFactory.ParseExpression(helper), name))
                .WithArgumentList(visited.ArgumentList.WithArguments(arguments));
        }

        private static ExpressionSyntax RestoreClrNullOrderingKey(ExpressionSyntax expression)
        {
            return RewriteOrderingKeyValues(expression, key => key.HasAnnotations(GeneratedNullKey)
                ? SyntaxFactory.ParenthesizedExpression(SyntaxFactory.LiteralExpression(SyntaxKind.NullLiteralExpression))
                : null, node => node.HasAnnotations(ObjectKeyConversion));
        }

        // Receiver ownership is decided in the full released-form scope before policy calls affect binding.
        private static bool ReleasedLinqCall(InvocationExpressionSyntax call, string helper)
        {
            if (call.Expression is not MemberAccessExpressionSyntax { Name: IdentifierNameSyntax name })
                return false;

            int count = call.ArgumentList.Arguments.Count;
            return name.Identifier.ValueText switch
            {
                "Count" or "ToArray" or "ToList" => count == 1,
                "Concat" => count == 2,
                "SequenceEqual" or "Contains" => count is 2 or 3,
                "Distinct" => count is 1 or 2 && IsBoundaryOperand(call, helper) == false,
                _ => false
            };
        }

        internal static bool IsBoundaryOperand(InvocationExpressionSyntax call, string helper)
        {
            SyntaxNode value = call;
            while (value.Parent is ParenthesizedExpressionSyntax) value = value.Parent;
            return value.Parent is CastExpressionSyntax { Type: PredefinedTypeSyntax type } cast && type.Keyword.IsKind(SyntaxKind.ObjectKeyword) &&
                cast.Parent is ArgumentSyntax { Parent: ArgumentListSyntax { Parent: InvocationExpressionSyntax boundary } } &&
                boundary.Expression is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "BoundaryObjects" } member && member.Expression.ToString() == helper;
        }
        private static InvocationExpressionSyntax LowerLinqCall(InvocationExpressionSyntax call, string helper)
        {
            var member = (MemberAccessExpressionSyntax)call.Expression;
            string name = member.Name.Identifier.ValueText;
            if (name == "Distinct")
            {
                if (TryGetDistinctArguments(call.ArgumentList, out var source, out var comparer, out var comparerFirst) == false) return call;
                var lowered = (InvocationExpressionSyntax)SyntaxFactory.ParseExpression(comparerFirst
                    ? $"{helper}.DistinctFromEnumerableComparerFirst((first, second))"
                    : $"{helper}.DistinctFromEnumerable((first, second))");
                var arguments = ((TupleExpressionSyntax)lowered.ArgumentList.Arguments[0].Expression).Arguments;
                var first = comparerFirst ? comparer : source;
                var second = comparerFirst ? source : comparer ?? SyntaxFactory.LiteralExpression(SyntaxKind.NullLiteralExpression);
                return lowered.ReplaceNodes(arguments, (argument, _) =>
                    argument.WithExpression((argument == arguments[0] ? first : second).WithoutTrivia())).WithTriviaFrom(call);
            }
            var target = member.WithExpression(SyntaxFactory.ParseExpression(helper));
            if (name is "Count" or "Concat" or "ToArray" or "ToList")
                target = target.WithName(SyntaxFactory.IdentifierName(SyntaxFactory.Identifier(member.Name.Identifier.LeadingTrivia,
                    name + "FromEnumerable", member.Name.Identifier.TrailingTrivia)));
            return call.WithExpression(target);
        }
        private static ExpressionSyntax RangeReceiver(InvocationExpressionSyntax selection)
        {
            TryGetRangeSource(selection, out int index);
            var range = index == -1 ? ((MemberAccessExpressionSyntax)selection.Expression).Expression : selection.ArgumentList.Arguments[index].Expression;
            return ((MemberAccessExpressionSyntax)((InvocationExpressionSyntax)range).Expression).Expression;
        }
        private static InvocationExpressionSyntax RangeCarrier(InvocationExpressionSyntax original, InvocationExpressionSyntax visited, string helper)
        {
            TryGetRangeSource(original, out int index);
            var range = index == -1 ? ((MemberAccessExpressionSyntax)visited.Expression).Expression : visited.ArgumentList.Arguments[index].Expression;
            var names = original.SyntaxTree.GetRoot().DescendantTokens().Concat(visited.DescendantTokens())
                .Where(token => token.IsKind(SyntaxKind.IdentifierToken)).Select(token => token.ValueText).ToHashSet();
            var parameter = "rangeSource" + original.SpanStart;
            for (var suffix = 1; names.Contains(parameter); suffix++) parameter = "rangeSource" + original.SpanStart + "_" + suffix;
            var source = (InvocationExpressionSyntax)SyntaxFactory.ParseExpression($"{parameter}(({FrameworkPrefix(helper)}System.Collections.Generic.IEnumerable<int>)(range))");
            var operand = ((ParenthesizedExpressionSyntax)((CastExpressionSyntax)source.ArgumentList.Arguments[0].Expression).Expression).Expression;
            var consumer = visited.ReplaceNode(range, source.ReplaceNode(operand, range.WithoutTrivia()));
            var carrier = (InvocationExpressionSyntax)SyntaxFactory.ParseExpression($"{helper}.RangeSource.Instance.ChooseRangeSource({parameter} => {parameter})");
            var lambda = (SimpleLambdaExpressionSyntax)carrier.ArgumentList.Arguments[0].Expression;
            return carrier.ReplaceNode(lambda.Body, consumer.WithoutTrivia()).WithTriviaFrom(original);
        }
        private static bool TryGetRangeSource(InvocationExpressionSyntax node, out int sourceIndex)
        {
            sourceIndex = -1;
            if (node.Expression is not MemberAccessExpressionSyntax { Name.Identifier.ValueText: "Select" or "SelectMany" } memberAccess)
                return false;

            if (memberAccess.Expression is not IdentifierNameSyntax { Identifier.ValueText: "Enumerable" })
                return IsEnumerableRange(memberAccess.Expression);

            return TryGetSourceIndex(node.ArgumentList, out sourceIndex) && IsEnumerableRange(node.ArgumentList.Arguments[sourceIndex].Expression);

            static bool IsEnumerableRange(ExpressionSyntax expression) =>
                expression is InvocationExpressionSyntax invocation && invocation.Expression.ToString() == "Enumerable.Range";
        }

        private static bool TryGetSourceIndex(ArgumentListSyntax argumentList, out int sourceIndex)
        {
            var arguments = argumentList.Arguments;
            for (sourceIndex = 0; sourceIndex < arguments.Count; sourceIndex++)
            {
                var name = arguments[sourceIndex].NameColon?.Name.Identifier.ValueText;
                if (name == "source" || name == null && sourceIndex == 0)
                    return true;
            }

            return false;
        }

        private static bool TryGetDistinctArguments(ArgumentListSyntax argumentList, out ExpressionSyntax source, out ExpressionSyntax comparer, out bool comparerFirst)
        {
            source = null;
            comparer = null;
            comparerFirst = false;
            var arguments = argumentList.Arguments;
            if (arguments.Count is < 1 or > 2)
                return false;

            for (var i = 0; i < arguments.Count; i++)
            {
                var argument = arguments[i];
                if (argument.RefKindKeyword.IsKind(SyntaxKind.None) == false)
                    return false;

                switch (argument.NameColon?.Name.Identifier.ValueText)
                {
                    case null when i == 0:
                    case "source":
                        if (source != null)
                            return false;
                        source = argument.Expression;
                        break;
                    case null when i == 1:
                    case "comparer":
                        if (comparer != null)
                            return false;
                        comparer = argument.Expression;
                        comparerFirst = source == null;
                        break;
                    default:
                        return false;
                }
            }

            return source != null;
        }

        internal static ExpressionSyntax Objects(ExpressionSyntax value, string helper) => Adapt(value,helper,"BoundaryObjects");
        internal static ExpressionSyntax Adapt(ExpressionSyntax value,string helper,string method) =>
            SyntaxFactory.InvocationExpression(SyntaxFactory.ParseExpression(helper + "." + method),
                SyntaxFactory.ArgumentList(SyntaxFactory.SingletonSeparatedList(SyntaxFactory.Argument(
                    SyntaxFactory.CastExpression(SyntaxFactory.PredefinedType(SyntaxFactory.Token(SyntaxKind.ObjectKeyword)),SyntaxFactory.ParenthesizedExpression(value)))))).WithTriviaFrom(value);
        internal static bool IsObjects(ITypeSymbol type) => type is INamedTypeSymbol
            { OriginalDefinition.SpecialType: SpecialType.System_Collections_Generic_IEnumerable_T, TypeArguments: [var element] } &&
            (element.SpecialType == SpecialType.System_Object || element.TypeKind == TypeKind.Dynamic);
        private static bool IsRangeSourceChoice(InvocationExpressionSyntax invocation) => IsAccess(invocation.Expression, RangeSourceChoice);

        // The receiver is checked instead of the call, which binds dynamically for a dynamic argument.

        private static bool IsHelperCall(SemanticModel semanticModel, InvocationExpressionSyntax invocation, INamedTypeSymbol dynamicEnumerable, INamedTypeSymbol rangeSource)
        {
            if (invocation.ArgumentList.Arguments is not [{ NameColon: null } argument])
                return false;

            var receiver = semanticModel.GetSymbolInfo(((MemberAccessExpressionSyntax)invocation.Expression).Expression).Symbol;
            return IsRangeSourceChoice(invocation)
                ? argument.Expression is SimpleLambdaExpressionSyntax consumer && GetRangeSource(consumer) != null &&
                  receiver is IFieldSymbol field && SymbolEqualityComparer.Default.Equals(field.ContainingType, rangeSource)
                : receiver is INamedTypeSymbol type && SymbolEqualityComparer.Default.Equals(type, dynamicEnumerable);
        }


        private static bool IsAccess(ExpressionSyntax expression, string[] names)
        {
            for (var i = names.Length - 1; i > 0; i--)
            {
                if (expression is not MemberAccessExpressionSyntax memberAccess || memberAccess.Name.Identifier.ValueText != names[i])
                    return false;

                expression = memberAccess.Expression;
            }

            return expression switch
            {
                IdentifierNameSyntax identifier => identifier.Identifier.ValueText == names[0],
                MemberAccessExpressionSyntax memberAccess => memberAccess.Name.Identifier.ValueText == names[0],
                _ => false
            };
        }


        private static InvocationExpressionSyntax GetRangeSource(SimpleLambdaExpressionSyntax consumer)
        {
            if (consumer.ExpressionBody == null)
                return null;

            var parameter = consumer.Parameter.Identifier.ValueText;
            var sources = consumer.ExpressionBody.DescendantNodes().OfType<InvocationExpressionSyntax>()
                .Where(invocation => invocation.Expression is IdentifierNameSyntax identifier && identifier.Identifier.ValueText == parameter)
                .Take(2)
                .ToList();
            return sources is [{ ArgumentList.Arguments: [{ NameColon: null }] } source] ? source : null;
        }


        private static bool SelectsObjectElements(SemanticModel semanticModel, InvocationExpressionSyntax choice)
        {
            return semanticModel.GetSymbolInfo(choice).Symbol is IMethodSymbol { ReducedFrom: not null };
        }


        private static ExpressionSyntax SelectRangeSource(InvocationExpressionSyntax choice, bool objectElements)
        {
            var consumer = (SimpleLambdaExpressionSyntax)choice.ArgumentList.Arguments[0].Expression;
            var body = consumer.ExpressionBody!;
            var source = GetRangeSource(consumer)!;
            var range = source.ArgumentList.Arguments[0].Expression;

            ExpressionSyntax selectedSource = objectElements
                ? SyntaxFactory.InvocationExpression(SyntaxFactory.ParseExpression("Enumerable.Cast<dynamic>"),
                    SyntaxFactory.ArgumentList(SyntaxFactory.SingletonSeparatedList(SyntaxFactory.Argument(range))))
                : SyntaxFactory.ParenthesizedExpression(range);
            return SyntaxFactory.ParenthesizedExpression(body.ReplaceNode(source, selectedSource.WithTriviaFrom(source)));
        }


    }
}
