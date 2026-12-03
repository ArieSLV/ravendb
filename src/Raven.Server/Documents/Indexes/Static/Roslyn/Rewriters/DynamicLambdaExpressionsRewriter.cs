using System;
using System.Collections.Generic;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Raven.Server.Documents.Indexes.Static.Roslyn.Rewriters
{
    public sealed class DynamicLambdaExpressionsRewriter : CSharpSyntaxRewriter
    {
        private readonly string _dynamicEnumerable;


        public DynamicLambdaExpressionsRewriter(string dynamicEnumerable)
        {
            _dynamicEnumerable = dynamicEnumerable;
        }

        public override SyntaxNode VisitParenthesizedLambdaExpression(ParenthesizedLambdaExpressionSyntax node)
        {
            if (node.Parent == null)
                return base.VisitParenthesizedLambdaExpression(node);

            var argument = node.Parent as ArgumentSyntax;
            if (argument == null)
                return base.VisitParenthesizedLambdaExpression(node);

            var argumentList = argument.Parent as ArgumentListSyntax;
            if (argumentList == null)
                return base.VisitParenthesizedLambdaExpression(node);

            var invocation = argumentList.Parent as InvocationExpressionSyntax;
            if (invocation == null)
                return base.VisitParenthesizedLambdaExpression(node);

            var identifier = invocation.Expression
                .DescendantNodes(descendIntoChildren: syntaxNode => true)
                .LastOrDefault(x => x.IsKind(SyntaxKind.IdentifierName)) as IdentifierNameSyntax;

            if (identifier == null)
                return base.VisitParenthesizedLambdaExpression(node);

            return HandleMethod(node, invocation, identifier.Identifier.Text);
        }

        public override SyntaxNode VisitSimpleLambdaExpression(SimpleLambdaExpressionSyntax node)
        {
            if (node.Parent == null)
                return base.VisitSimpleLambdaExpression(node);

            var argument = node.Parent as ArgumentSyntax;
            if (argument == null)
                return base.VisitSimpleLambdaExpression(node);

            var argumentList = argument.Parent as ArgumentListSyntax;
            if (argumentList == null)
                return base.VisitSimpleLambdaExpression(node);

            var invocation = argumentList.Parent as InvocationExpressionSyntax;
            if (invocation == null)
                return base.VisitSimpleLambdaExpression(node);

            var identifier = invocation.Expression
                .DescendantNodes(descendIntoChildren: syntaxNode => true)
                .LastOrDefault(x => x.IsKind(SyntaxKind.IdentifierName)) as IdentifierNameSyntax;

            if (identifier == null)
                return base.VisitSimpleLambdaExpression(node);

            return HandleMethod(node, invocation, identifier.Identifier.Text);
        }

        private SyntaxNode HandleMethod(LambdaExpressionSyntax node, InvocationExpressionSyntax invocation, string method)
        {
            SyntaxNode result = RewriteLambda(node, invocation, method);
            // A static sequence and its callback occupy separate arguments. Preserve which delegate Raven inserted.
            if (invocation.ArgumentList.Arguments.Count > 1 && HasOnlyImplicitParameters(node) &&
                result is CastExpressionSyntax { Type: GenericNameSyntax { Identifier.ValueText: "Func" } type } cast)
                return cast.WithType(SyntaxFactory.ParseTypeName(GeneratedSourceSelector.FrameworkPrefix(_dynamicEnumerable) + "System." + type));

            return result;
        }

        private SyntaxNode RewriteLambda(LambdaExpressionSyntax node, InvocationExpressionSyntax invocation, string method)
        {
            switch (method)
            {
                case "OrderBy":
                case "OrderByDescending":
                case "ThenBy":
                case "ThenByDescending":
                    if (node is ParenthesizedLambdaExpressionSyntax { ParameterList.Parameters.Count: not 1 } ||
                        GeneratedSourceSelector.HasArrayOrderingSource(invocation, out _) == false)
                        return Visit(ModifyLambdaForSelect(node, invocation));

                    node = GeneratedSourceSelector.WithOrderingKeys(node,
                        key => PreserveClrNullOrderingKey(key, GeneratedSourceSelector.FrameworkPrefix(_dynamicEnumerable)));

                    if (HasOnlyImplicitParameters(node))
                        return Visit(SyntaxFactory.ParseExpression($"({GeneratedSourceSelector.FrameworkPrefix(_dynamicEnumerable)}System.Func<dynamic, dynamic>)({node})"));

                    return node is SimpleLambdaExpressionSyntax simple
                        ? base.VisitSimpleLambdaExpression(simple)
                        : base.VisitParenthesizedLambdaExpression((ParenthesizedLambdaExpressionSyntax)node);

                case "Select":
                case "ToDictionary":
                case "ToLookup":
                case "GroupBy":
                case "Recurse":
                    return Visit(ModifyLambdaForSelect(node, invocation));
                case "SelectMany":
                    return ModifyLambdaForSelectMany(node, invocation);
                case "Sum":
                case "Average":
                    return Visit(ModifyLambdaForNumerics(node));
                case "Max":
                case "Min":
                    return Visit(ModifyLambdaForMinMax(node));
                case "Any":
                case "All":
                case "First":
                case "FirstOrDefault":
                case "Last":
                case "LastOrDefault":
                case "Single":
                case "Where":
                case "Count":
                case "LongCount":
                case "SingleOrDefault":
                    return Visit(ModifyLambdaForBools(node));
                case nameof(List<object>.FindIndex):
                case nameof(List<object>.FindLastIndex):
                    return Visit(ModifyLambdaForPredicates(node));
                case "Zip":
                    return Visit(ModifyLambdaForZip(node));
                case "Aggregate":
                case "Join":
                case "GroupJoin":
                    return Visit(ModifyLambdaForAggregate(node));
                case "TakeWhile":
                case "SkipWhile":
                    return Visit(ModifyLambdaForTakeSkipWhile(node));
            }

            return node;
        }

        private static bool HasOnlyImplicitParameters(LambdaExpressionSyntax lambda)
        {
            return lambda switch
            {
                SimpleLambdaExpressionSyntax simple => simple.Parameter is { Type: null, Modifiers.Count: 0 },
                ParenthesizedLambdaExpressionSyntax { ReturnType: null } parenthesized =>
                    parenthesized.ParameterList.Parameters.All(parameter => parameter is { Type: null, Modifiers.Count: 0 }),
                _ => false
            };
        }

        private static ExpressionSyntax PreserveClrNullOrderingKey(ExpressionSyntax expression, string framework)
        {
            // Carry generated null-key intent through reparsing; ownership is decided in the selector.
            return GeneratedSourceSelector.RewriteOrderingKeyValues(expression, key =>
                key is LiteralExpressionSyntax literal && literal.IsKind(SyntaxKind.NullLiteralExpression) && NullRewriter.ShouldApply(literal)
                    ? SyntaxFactory.ParseExpression(framework + typeof(DynamicNullObject).FullName + ".ExplicitNull")
                    : null, _ => true);
        }

        private static SyntaxNode ModifyLambdaForMinMax(LambdaExpressionSyntax node)
        {
            var lambda = node as SimpleLambdaExpressionSyntax;
            if (lambda == null)
                throw new InvalidOperationException($"Invalid lambda expression: {node}");

            var alreadyCasted = GetAsCastExpression(lambda.Body);

            if (alreadyCasted != null)
            {
                return SyntaxFactory.ParseExpression($"(Func<dynamic, {alreadyCasted.Type}>)({lambda})");
            }

            return SyntaxFactory.ParseExpression($"(Func<dynamic, IComparable>)({lambda})");
        }

        private static SyntaxNode ModifyLambdaForBools(LambdaExpressionSyntax node)
        {
            var parentInvocation = GetInvocationParent(node);
            switch (parentInvocation)
            {
                case "ToDictionary":
                    return SyntaxFactory.ParseExpression($"(Func<KeyValuePair<dynamic, dynamic>, bool>)({node})");
                default:
                    // Keep the predicate node and its annotations when adding the delegate cast.
                    return SyntaxFactory.CastExpression(SyntaxFactory.ParseTypeName("Func<dynamic, bool>"), SyntaxFactory.ParenthesizedExpression(node));
            }
        }
        private static string GetInvocationParent(SyntaxNode node)
        {
            if (node == null)
            {
                return "";
            }
            if (node.Parent is InvocationExpressionSyntax parent)
            {
                return GetParentMethod(parent);
            }
            return GetInvocationParent(node.Parent);
        }

        private static SyntaxNode ModifyLambdaForPredicates(LambdaExpressionSyntax node)
        {
            return SyntaxFactory.ParseExpression($"(Predicate<dynamic>)({node})");
        }

        private SyntaxNode ModifyLambdaForSelectMany(LambdaExpressionSyntax node, InvocationExpressionSyntax currentInvocation)
        {
            if (currentInvocation.ArgumentList.Arguments.Count == 0)
                return node;

            var parentInvocation = GetInvocationParent(node);
            if (currentInvocation.ArgumentList.Arguments.Count > 0 && currentInvocation.ArgumentList.Arguments[0].Expression == node)
            {
                if (node is SimpleLambdaExpressionSyntax)
                {
                    switch (parentInvocation)
                    {
                        case "ToDictionary":
                            if (IsSelectManyCalledOnValueCollection(currentInvocation))
                            {
                                if (IsDictionaryReturned(node))
                                    return Visit(SyntaxFactory.ParseExpression($"(Func<dynamic, IEnumerable<KeyValuePair<dynamic, dynamic>>>)({node})"));

                                return Visit(SyntaxFactory.ParseExpression($"(Func<dynamic, IEnumerable<dynamic>>)({node})"));
                            }
                            else
                            {
                                if (IsDictionaryReturned(node))
                                    return Visit(SyntaxFactory.ParseExpression($"(Func<KeyValuePair<dynamic, dynamic>, IEnumerable<KeyValuePair<dynamic, dynamic>>>)({node})"));
                        
                                return Visit(SyntaxFactory.ParseExpression($"(Func<KeyValuePair<dynamic, dynamic>, IEnumerable<dynamic>>)({node})"));
                            }
                        default:
                            return Visit(SyntaxFactory.ParseExpression($"(Func<dynamic, IEnumerable<dynamic>>)({ModifyLambdaForDynamicEnumerable(node)})"));
                    }
                }
                else
                {
                    switch (parentInvocation)
                    {
                        case "ToDictionary":
                            return Visit(SyntaxFactory.ParseExpression($"(Func<KeyValuePair<dynamic, dynamic>, int, IEnumerable<KeyValuePair<dynamic, dynamic>>>)({node})"));
                        default:
                            return Visit(SyntaxFactory.ParseExpression($"(Func<dynamic, int, IEnumerable<KeyValuePair<dynamic, dynamic>>>)({node})"));
                    }
                }
            }

            if (currentInvocation.ArgumentList.Arguments.Count > 1 && currentInvocation.ArgumentList.Arguments[1].Expression == node)
            {
                switch (parentInvocation)
                {
                    case "ToDictionary":
                        return Visit(SyntaxFactory.ParseExpression($"(Func<KeyValuePair<dynamic, dynamic>, KeyValuePair<dynamic, dynamic>, KeyValuePair<dynamic, dynamic>>)({node})"));
                    default:
                        return Visit(SyntaxFactory.ParseExpression($"(Func<dynamic, dynamic, dynamic>)({node})"));
                }
            }

            return node;
        }

        private static bool IsSelectManyCalledOnValueCollection(InvocationExpressionSyntax invocation)
        {
            if (invocation.Expression is MemberAccessExpressionSyntax selectManyMemberAccess)
            {
                if (selectManyMemberAccess.Expression is ObjectCreationExpressionSyntax objectCreation)
                {
                    if (objectCreation.Type is IdentifierNameSyntax type && type.Identifier.Text == "DynamicArray")
                    {
                        if (objectCreation.ArgumentList?.Arguments[0].Expression is MemberAccessExpressionSyntax memberAccess)
                        {
                            if (memberAccess.Name.Identifier.Text == "Values")
                                return true;
                        }
                    }
                }
            }

            return false;
        }

        private static bool IsDictionaryReturned(LambdaExpressionSyntax node)
        {
            if (node is SimpleLambdaExpressionSyntax lambda)
            {
                if (lambda.Body is InvocationExpressionSyntax lambdaBody)
                {
                    if (lambdaBody.Expression is MemberAccessExpressionSyntax expression)
                    {
                        if (expression.Name.Identifier.Text == "ToDictionary")
                            return true;
                    }
                }
            }
            
            return false;
        }
        private static SyntaxNode ModifyLambdaForDynamicEnumerable(LambdaExpressionSyntax node)
        {
            var lambda = node as SimpleLambdaExpressionSyntax;
            if (lambda == null)
                throw new InvalidOperationException($"Invalid lambda expression: {node}");

            var alreadyCasted = GetAsCastExpression(lambda.Body);

            if (alreadyCasted != null)
            {
                return SyntaxFactory.ParseExpression($"{lambda.WithBody(lambda.Body)}");
            }

            var cast = SyntaxFactory.ParseExpression($"Enumerable.Cast<dynamic>({lambda.Body})");

            return SyntaxFactory.ParseExpression($"{lambda.WithBody(cast)}");
        }
        
        private static SyntaxNode ModifyLambdaForSelect(LambdaExpressionSyntax node, InvocationExpressionSyntax currentInvocation)
        {
            var parentMethod = GetParentMethod(currentInvocation);

            switch (parentMethod)
            {
                case "GroupBy":
                    return SyntaxFactory.ParseExpression($"(Func<IGrouping<dynamic, dynamic>, dynamic>)({node})");
                default:
                {
                    if (node is SimpleLambdaExpressionSyntax)
                        return SyntaxFactory.ParseExpression($"(Func<dynamic, dynamic>)({node})");
                    else
                        return SyntaxFactory.ParseExpression($"(Func<dynamic, int, dynamic>)({node})");

                }
            }
        }

        private static string GetParentMethod(InvocationExpressionSyntax currentInvocation)
        {
            var invocation = currentInvocation.Expression
                .DescendantNodes(descendIntoChildren: syntaxNode => true)
                .FirstOrDefault(x => x.IsKind(SyntaxKind.InvocationExpression)) as InvocationExpressionSyntax;

            var member = invocation?.Expression as MemberAccessExpressionSyntax;
            return member?.Name.Identifier.Text;
        }

        private static SyntaxNode ModifyLambdaForNumerics(LambdaExpressionSyntax node)
        {
            var lambda = node as SimpleLambdaExpressionSyntax;
            if (lambda == null)
                throw new InvalidOperationException($"Invalid lambda expression: {node}");

            var alreadyCasted = GetAsCastExpression(lambda.Body);

            if (alreadyCasted != null)
            {
                return SyntaxFactory.ParseExpression($"(Func<dynamic, {alreadyCasted.Type}>)({lambda})");
            }

            var cast = (CastExpressionSyntax)SyntaxFactory.ParseExpression($"(decimal)({lambda.Body})");

            return SyntaxFactory.ParseExpression($"(Func<dynamic, decimal>)({lambda.WithBody(cast)})");
        }

        private static SyntaxNode ModifyLambdaForZip(LambdaExpressionSyntax node)
        {
            return SyntaxFactory.ParseExpression($"(Func<dynamic, dynamic, dynamic>)({node})");
        }

        private static SyntaxNode ModifyLambdaForAggregate(LambdaExpressionSyntax node)
        {
            var cast = node is SimpleLambdaExpressionSyntax ? "Func<dynamic, dynamic>" : "Func<dynamic, dynamic, dynamic>";
            return SyntaxFactory.ParseExpression($"({cast})({node})");
        }

        private static SyntaxNode ModifyLambdaForTakeSkipWhile(LambdaExpressionSyntax node)
        {
            var cast = node is SimpleLambdaExpressionSyntax ? "Func<dynamic, bool>" : "Func<dynamic, int, bool>";
            return SyntaxFactory.ParseExpression($"({cast})({node})");
        }

        private static CastExpressionSyntax GetAsCastExpression(CSharpSyntaxNode expressionBody)
        {
            var castExpression = expressionBody as CastExpressionSyntax;
            if (castExpression != null)
                return castExpression;
            var parametrizedNode = expressionBody as ParenthesizedExpressionSyntax;
            if (parametrizedNode != null)
                return GetAsCastExpression(parametrizedNode.Expression);
            return null;
        }
    }
}
