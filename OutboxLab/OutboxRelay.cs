using Dapper;
using Npgsql;

public class OutboxRelay : BackgroundService
{
    private readonly DbConnectionFactory _factory;
    private readonly RabbitPublisher _publisher;

    public OutboxRelay(DbConnectionFactory factory, RabbitPublisher publisher)
        => (_factory, _publisher) = (factory, publisher);

    private const string TakeBatchSql = """
        SELECT id, type, payload::text AS payload
        FROM outbox_messages
        WHERE dispatched_at IS NULL
        ORDER BY created_at
        LIMIT 50
        FOR UPDATE SKIP LOCKED;
        """;

    private const string MarkSql = """
        UPDATE outbox_messages SET dispatched_at = now()
        WHERE id = ANY(@Ids);
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await DispatchBatchAsync(ct);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[relay] ошибка: {ex.Message}");
            }
            await Task.Delay(1000, ct);
        }
    }

    private async Task DispatchBatchAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        var batch = (await conn.QueryAsync<OutboxRow>(
            new CommandDefinition(TakeBatchSql, transaction: tx, cancellationToken: ct)))
            .ToList();

        foreach (var row in batch)
        {
            _publisher.Publish(row.Type, row.Payload);
            Console.WriteLine($"[relay] published {row.Id} ({row.Type})");
        }

        if (batch.Count > 0)
        {
            await conn.ExecuteAsync(new CommandDefinition(
                MarkSql,
                new { Ids = batch.Select(b => b.Id).ToArray() },
                transaction: tx,
                cancellationToken: ct));
        }

        await tx.CommitAsync(ct);
    }

    private class OutboxRow
    {
        public Guid Id { get; set; }
        public string Type { get; set; } = null!;
        public string Payload { get; set; } = null!;
    }
}
