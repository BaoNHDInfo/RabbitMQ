using CommandLine;
using RabbitMQ.Client;
using System.Text;

namespace Producer
{
    class Program
    {
        public class Options
        {
            [Option("type", Required = true, HelpText = "The exchange type to be used")]
            public string MessageType { get; set; } = "";
            [Option('k', "keys", Required = false, HelpText = "Routing keys for this message")]
            public IEnumerable<string> Keys { get; set; } = new List<string>();
            [Value(0, Required = true, HelpText = "The message to be sent")]
            public string Message { get; set; } = "";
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

                    var body = Encoding.UTF8.GetBytes($"{opt.Message}");

                    var properties = new BasicProperties
                    {
                        Persistent = true
                    };

                    switch (opt.MessageType)
                    {
                        case "direct":
                            foreach (var key in opt.Keys)
                            {
                                await channel.BasicPublishAsync(exchange: "demo_direct", routingKey: key, body: body, mandatory: true,
                                    basicProperties: properties);
                            }
                            Console.WriteLine($"[x] Sent {opt.Message}");
                            return;
                        case "fanout":
                            await channel.BasicPublishAsync(exchange: "demo_fanout", routingKey: string.Empty, body: body, mandatory: true,
                                basicProperties: properties);
                            Console.WriteLine($"[x] Sent {opt.Message}");
                            return;
                        case "topic":
                            foreach (var key in opt.Keys)
                            {
                                await channel.BasicPublishAsync(exchange: "demo_topic", routingKey: key, body: body, mandatory: true,
                                    basicProperties: properties);
                            }
                            Console.WriteLine($"[x] Sent {opt.Message}");
                            return;
                    }
                }))
            .WithNotParsedAsync(async (errs) =>
            {
                foreach (var err in errs)
                {
                    Console.WriteLine(err);
                }
            });
        }
    }
}