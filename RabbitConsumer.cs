using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

public class RabbitConsumer : IDisposable
{
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public RabbitConsumer(IConfiguration config)
    {
        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMq:Host"] ?? "localhost",
            UserName = config["RabbitMq:UserName"] ?? "rabbit",
            Password = config["RabbitMq:Password"] ?? "rabbit",
            AutomaticRecoveryEnabled = true,   // авто-восстановление соединения
            DispatchConsumersAsync = true      // асинхронная обработка сообщений
        };
        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        // Та же очередь и те же параметры, что объявлял producer прошлой работы.
        // Иначе — PRECONDITION_FAILED.
        _channel.QueueDeclare(
            queue: "orders.events",
            durable: true,
            exclusive: false,
            autoDelete: false);

        // Не отдавать потребителю больше 10 неподтверждённых сообщений
        _channel.BasicQos(prefetchSize: 0, prefetchCount: 10, global: false);
    }

    public void Start(Func<BasicDeliverEventArgs, Task> onMessage)
    {
        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) => await onMessage(ea);

        _channel.BasicConsume(
            queue: "orders.events",
            autoAck: false,      // подтверждение вручную, после обработки
            consumer: consumer);
    }

    public void Ack(ulong deliveryTag)
        => _channel.BasicAck(deliveryTag, multiple: false);

    public void Nack(ulong deliveryTag, bool requeue)
        => _channel.BasicNack(deliveryTag, multiple: false, requeue: requeue);

    public void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
    }
}
