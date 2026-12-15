using System.Linq.Expressions;

namespace Infrastructure.Messaging.Outbox;

internal static class OutboxCleanupQuery
{
    internal static Expression<Func<OutboxMessage, bool>> Matches(OutboxCleanupAuthorization authorization)
    {
        var parameter = Expression.Parameter(typeof(OutboxMessage), "message");
        Expression body = Expression.Constant(false);
        foreach (var binding in authorization.Bindings)
        {
            Expression<Func<OutboxMessage, bool>> match = message =>
                message.LogicalRoute == binding.LogicalRoute
                && message.ContractId == binding.ContractId
                && message.ContractVersion == binding.ContractVersion
                && message.ContentType == binding.ContentType
                && message.TransportName == binding.TransportName
                && message.BindingVersion == binding.BindingVersion
                && message.Destination == binding.Destination
                && (binding.RetiredAtUtc == null || message.OccurredAtUtc < binding.RetiredAtUtc);
            var rewritten = new ParameterReplacement(match.Parameters[0], parameter).Visit(match.Body);
            body = Expression.OrElse(body, rewritten);
        }

        return Expression.Lambda<Func<OutboxMessage, bool>>(body, parameter);
    }

    internal static Expression<Func<OutboxMessage, bool>> Negate(Expression<Func<OutboxMessage, bool>> predicate) =>
        Expression.Lambda<Func<OutboxMessage, bool>>(Expression.Not(predicate.Body), predicate.Parameters);

    private sealed class ParameterReplacement(ParameterExpression source, ParameterExpression target) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => node == source ? target : node;
    }
}
