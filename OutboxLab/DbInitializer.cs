using Dapper;
using Npgsql;

public class DbInitializer : BackgroundService
{
    private readonly DbConnectionFactory _factory;

    public DbInitializer(DbConnectionFactory factory) => _factory = factory;

    private const string Sql = """
        CREATE TABLE IF NOT EXISTS orders (
            id          uuid PRIMARY KEY,
            customer    text NOT NULL,
            amount      numeric(10,2) NOT NULL,
            status      text NOT NULL,
            created_at  timestamptz NOT NULL DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS outbox_messages (
            id             uuid PRIMARY KEY,
            type           text NOT NULL,
            payload        jsonb NOT NULL,
            created_at     timestamptz NOT NULL DEFAULT now(),
            dispatched_at  timestamptz
        );

        CREATE INDEX IF NOT EXISTS ix_outbox_pending
            ON outbox_messages (created_at)
            WHERE dispatched_at IS NULL;
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await conn.ExecuteAsync(Sql);
        Console.WriteLine("[db] схема готова");
    }
}
