using System.Collections.Generic;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Raven.Server.Documents.Indexes.Static.Roslyn.Rewriters
{
    public sealed class DynamicInvocationExpressionsRewriter : CSharpSyntaxRewriter
    {
        private static readonly TypeSyntax EnumerableOfDynamic = SyntaxFactory.ParseTypeName("IEnumerable<dynamic>");

        private readonly string _dynamicEnumerable;

        public DynamicInvocationExpressionsRewriter(string dynamicEnumerable)
        {
            _dynamicEnumerable = dynamicEnumerable;
        }

        public override SyntaxNode VisitInvocationExpression(InvocationExpressionSyntax node)
        {
            var expression = node.Expression.ToString();
            switch (expression)
            {
                case "Enumerable.Range":
                    return HandleEnumerableRange(node);
                case "Enumerable.Distinct":
                    return HandleEnumerableDistinct(node);
                case "Enumerable.Count":
                    return HandleEnumerableCount(node);
            }

            return base.VisitInvocationExpression(node);
        }

        private SyntaxNode HandleEnumerableCount(InvocationExpressionSyntax node)
        {
            if (node.ArgumentList.Arguments.Count != 1)
                return base.VisitInvocationExpression(node);

            var visited = (InvocationExpressionSyntax)base.VisitInvocationExpression(node)!;
            if (visited.Expression is not MemberAccessExpressionSyntax)
                return visited;

            // Only a top-level Count gets the IEnumerable<dynamic> cast; nested calls preserve the source element type for their consumer.
            if (IsNestedInRewrittenCall(node) == false)
            {
                var argument = visited.ArgumentList.Arguments[0];
                var cast = SyntaxFactory.CastExpression(EnumerableOfDynamic, SyntaxFactory.ParenthesizedExpression(argument.Expression));
                visited = visited.WithArgumentList(visited.ArgumentList.WithArguments(visited.ArgumentList.Arguments.Replace(argument, argument.WithExpression(cast))));
            }

            return visited;
        }

        private SyntaxNode HandleEnumerableDistinct(InvocationExpressionSyntax node)
        {
            if (IsNestedInRewrittenCall(node) == false)
                return SyntaxFactory.ParseExpression($"{_dynamicEnumerable}.BoundaryObjects((object)({base.VisitInvocationExpression(node)}))");

            return base.VisitInvocationExpression(node);
        }

        private SyntaxNode HandleEnumerableRange(InvocationExpressionSyntax node)
        {
            var parentMethod = GetParentMethod(node);
            switch (parentMethod)
            {
                case "Select":
                case "SelectMany":
                case "Enumerable.ToDictionary":
                    if (IsNestedInRewrittenCall(node) == false)
                        return SyntaxFactory.ParseExpression($"{base.VisitInvocationExpression(node)}.Cast<dynamic>()");
                    break;
            }

            return base.VisitInvocationExpression(node);
        }

        private static bool IsNestedInRewrittenCall(SyntaxNode node)
        {
            for (var parent = node.Parent; parent != null; parent = parent.Parent)
            {
                if (parent is not InvocationExpressionSyntax invocation)
                    continue;

                switch (invocation.Expression.ToString())
                {
                    case "Enumerable.Count":
                    case "Enumerable.Distinct":
                    case "Enumerable.Range" when GetParentMethod(invocation) is "Select" or "SelectMany":
                        return true;
                }
            }

            return false;
        }

        private static string GetParentMethod(InvocationExpressionSyntax currentInvocation)
        {
            if (currentInvocation.Parent is MemberAccessExpressionSyntax member)
                return member.Name.Identifier.Text;

            var argument = GetArgument(currentInvocation);
            if (argument == null)
                return null;

            var argumentList = argument.Parent as ArgumentListSyntax;
            if (argumentList == null)
                return null;

            var invocation = argumentList.Parent as InvocationExpressionSyntax;
            if (invocation == null)
                return null;

            member = invocation.Expression as MemberAccessExpressionSyntax;
            if (member == null)
                return null;

            return member.Name.Identifier.Text;

            static ArgumentSyntax GetArgument(InvocationExpressionSyntax node)
            {
                var parent = node.Parent;

                if (parent is ArgumentSyntax a)
                    return a;

                if (parent is CastExpressionSyntax ces)
                    parent = ces.Parent; // unwrapping

                var e = parent as SimpleLambdaExpressionSyntax;
                return e?.Parent as ArgumentSyntax;
            }
        }
    }
}
