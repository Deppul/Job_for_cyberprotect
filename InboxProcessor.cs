using Dapper;
using Npgsql;

public class InboxProcessor
{
    private readonly DbConnectionFactory _factory;

    public InboxProcessor(DbConnectionFactory factory) => _factory = factory;

    private const string MarkSql = """
        INSERT INTO inbox.inbox_messages (message_id, type)
        VALUES (@MessageId, @Type)
        ON CONFLICT (message_id) DO NOTHING;
        """;

    private const string WorkSql = """
        INSERT INTO inbox.orders (id, customer, amount, status)
        VALUES (@OrderId, @Customer, @Amount, 'processed');
        """;

    /// <summary>
    /// Возвращает true, если сообщение обработано впервые,
    /// false — если это дубликат (работа не выполнялась).
    /// </summary>
    public async Task<bool> ProcessAsync(
        Guid messageId, string type, OrderCreatedEvent evt,
        CancellationToken ct = default)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        // Шаг 1: пробуем занять message_id. Ключевая операция:
        // ON CONFLICT DO NOTHING атомарно проверяет и занимает,
        // поэтому гонка двух потребителей безопасна.
        var inserted = await conn.ExecuteAsync(new CommandDefinition(
            MarkSql,
            new { MessageId = messageId, Type = type },
            transaction: tx,
            cancellationToken: ct));

        if (inserted == 0)
        {
            await tx.CommitAsync(ct);
            Console.WriteLine($"[inbox] дубликат {messageId} — пропущен");
            return false;
        }

        // Шаг 2: «работа». Запись в таблицу inbox.orders.
        await conn.ExecuteAsync(new CommandDefinition(
            WorkSql,
            new { evt.OrderId, evt.Customer, evt.Amount },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
        Console.WriteLine($"[inbox] обработано {messageId} (заказ {evt.OrderId}, {evt.Customer})");
        return true;
    }
}
