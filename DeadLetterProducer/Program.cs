using System.Text;
using RabbitMQ.Client;

var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

await channel.ExchangeDeclareAsync("demo_dl_exchange", ExchangeType.Direct);

var body = Encoding.UTF8.GetBytes("Hello Dead Letter");

await channel.BasicPublishAsync(exchange: "", routingKey: "main_queue", body: body, mandatory: true, basicProperties: new BasicProperties
{
    Persistent = true,
});

Console.WriteLine($"[+] Sent: Hello Dead Letter");