using Dapper;
using Npgsql;

public class OrderWriter
{
    private readonly DbConnectionFactory _factory;

    public OrderWriter(DbConnectionFactory factory) => _factory = factory;

    private const string Sql = """
        INSERT INTO orders (id, customer, amount, status)
        VALUES (@Id, @Customer, @Amount, 'created');

        INSERT INTO outbox_messages (id, type, payload)
        VALUES (
            @EventId,
            'order.created',
            jsonb_build_object(
                'eventId',   @EventId,
                'orderId',   @Id,
                'customer',  @Customer,
                'amount',    @Amount,
                'createdAt', now()
            )
        );
        """;

    public async Task CreateOrderAsync(string customer, decimal amount, CancellationToken ct = default)
    {
        var orderId = Guid.NewGuid();
        var eventId = Guid.NewGuid();

        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        await conn.ExecuteAsync(new CommandDefinition(
            Sql,
            new { Id = orderId, EventId = eventId, Customer = customer, Amount = amount },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
    }
}
