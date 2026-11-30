using System.Text;
using System.Text.Json;

public class InboxConsumerService : BackgroundService
{
    private readonly RabbitConsumer _consumer;
    private readonly InboxProcessor _processor;

    public InboxConsumerService(RabbitConsumer consumer, InboxProcessor processor)
        => (_consumer, _processor) = (consumer, processor);

    public static readonly JsonSerializerOptions Options = new()
    {
        PropertyNameCaseInsensitive = true
    };

    protected override Task ExecuteAsync(CancellationToken ct)
    {
        _consumer.Start(async ea =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(json, Options);

                if (evt is null)
                {
                    Console.WriteLine("[inbox] нечитаемый payload — отброшен");
                    _consumer.Ack(ea.DeliveryTag);
                    return;
                }

                var type = ea.BasicProperties?.Type ?? "unknown";
                await _processor.ProcessAsync(evt.EventId, type, evt, ct);
                _consumer.Ack(ea.DeliveryTag);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[inbox] ошибка обработки: {ex.Message} — requeue");
                _consumer.Nack(ea.DeliveryTag, requeue: true);
            }
        });

        return Task.CompletedTask;
    }
}
