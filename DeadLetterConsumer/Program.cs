using System.Security;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

await channel.ExchangeDeclareAsync("demo_dl_exchange", ExchangeType.Direct);

await channel.QueueDeclareAsync("main_queue", durable: false, exclusive: true, autoDelete: true, arguments: new Dictionary<string, object?>
{
    { "x-dead-letter-exchange", "demo_dl_exchange" },
    { "x-dead-letter-routing-key", "retry_queue" }
});

await channel.QueueDeclareAsync(queue: $"retry_queue", durable: false, exclusive: true, autoDelete: true, arguments: new Dictionary<string, object?>
    {
        { "x-message-ttl", 5000 },
        { "x-dead-letter-exchange", "" },
        { "x-dead-letter-routing-key", "main_queue" }
    });
await channel.QueueBindAsync(queue: $"retry_queue", exchange: "demo_dl_exchange", routingKey: $"retry_queue");


Console.WriteLine("[*] Waiting for messages.");

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (model, ea) =>
{
    var headers = ea.BasicProperties.Headers;

    if (headers == null)
    {
        Console.WriteLine("Reject count: 1");
        await channel.BasicRejectAsync(ea.DeliveryTag, requeue: false);
    }
    else
    {
        var death = (List<object>)headers["x-death"]!;

        var death_count = (long)((Dictionary<string, object>)death[0])["count"];

        if (death_count < 5)
        {
            Console.WriteLine($"Reject count: {death_count + 1}");
            await channel.BasicRejectAsync(ea.DeliveryTag, requeue: false);
        }
        else
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);
            Console.WriteLine($"[+] Got message: {message}");
            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        }
    }
};

await channel.BasicConsumeAsync(queue: "main_queue", autoAck: false, consumer: consumer);

Console.WriteLine("Press [enter] to exit.");
Console.ReadLine();