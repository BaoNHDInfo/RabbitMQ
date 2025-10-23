using CommandLine;
using Microsoft.VisualBasic;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;



namespace Consumer
{
    class Program
    {
        public class Options
        {
            [Option('d', "direct_keys", Required = true, HelpText = "Direct keys for this consumer")]
            public IEnumerable<string> DirectKeys { get; set; } = new List<string>();

            [Option('t', "topic_keys", Required = true, HelpText = "Topic keys for this consumer")]
            public IEnumerable<string> TopicKeys { get; set; } = new List<string>();
        }

        static async Task Main(string[] args)
        {
            await (await Parser.Default.ParseArguments<Options>(args)
                .WithParsedAsync(async (opt) =>
                {
                    var factory = new ConnectionFactory { HostName = "localhost" };
                    using var connection = await factory.CreateConnectionAsync();
                    using var channel = await connection.CreateChannelAsync();

                    await channel.ExchangeDeclareAsync(exchange: "demo_direct", type: ExchangeType.Direct);
                    await channel.ExchangeDeclareAsync(exchange: "demo_fanout", type: ExchangeType.Fanout);
                    await channel.ExchangeDeclareAsync(exchange: "demo_topic", type: ExchangeType.Topic);

                    var queue = await channel.QueueDeclareAsync();
                    var queueName = queue.QueueName;

                    await channel.QueueBindAsync(exchange: "demo_fanout", queue: queueName, routingKey: string.Empty);

                    foreach (var d_key in opt.DirectKeys)
                    {
                        await channel.QueueBindAsync(exchange: "demo_direct", queue: queueName, routingKey: d_key);
                    }

                    foreach (var t_key in opt.TopicKeys)
                    {
                        await channel.QueueBindAsync(exchange: "demo_topic", queue: queueName, routingKey: t_key);
                    }

                    Console.WriteLine("[*] Waiting for messages.");

                    var consumer = new AsyncEventingBasicConsumer(channel);
                    consumer.ReceivedAsync += async (model, ea) =>
                    {
                        byte[] body = ea.Body.ToArray();
                        var message = Encoding.UTF8.GetString(body);
                        Console.WriteLine($"[x] {message}");

                        await channel.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
                    };

                    await channel.BasicConsumeAsync(queueName, autoAck: false, consumer: consumer);

                    Console.WriteLine("Press [enter] to exit.");
                    Console.ReadLine();
                }))
                .WithNotParsedAsync(async (errs) =>
                {
                    foreach (var err in errs)
                    {
                        Console.WriteLine($"{err}");
                    }
                });
        }
    }
}