using Confluent.Kafka;
using System.Text;

public class KafkaBatchProducer
{
    private static int _numeberMessages => 10;

    public static async Task ProduceBatchAsync(IEnumerable<(string Key, string Value)> items)
    {
        Console.WriteLine($"Execute: {nameof(ProduceBatchAsync)}");
        var config = new ProducerConfig
        {
            BootstrapServers = "localhost:9092",
            // Throughput & batching
            LingerMs = 10,                 // wait up to 10ms to form a bigger batch
            BatchSize = 1_000_000,         // bytes per-batch per-partition (~1 MB)
            CompressionType = CompressionType.Lz4,
            Acks = Acks.All,
            EnableIdempotence = true,      // safe retries w/o duplicates
            MessageSendMaxRetries = 5,
            RetryBackoffMs = 200
        };

        using var producer = new ProducerBuilder<string, string>(config).Build();
        var topic = "ordersBatch";

        // Fire a lot of ProduceAsync calls, then await them together.
        var tasks = items.Select(i =>
        {
            var msg = new Message<string, string>
            {
                Key = i.Key,                         // partitioning by key
                Value = i.Value,
                Headers = new Headers
                {
                    { "source", Encoding.UTF8.GetBytes("order-service") },
                    { "event-type", Encoding.UTF8.GetBytes("order-batch") }
                }
            };

            return producer.ProduceAsync(topic, msg);
        }).ToArray();

        // Await all delivery reports (still batched on the wire by the producer).
        var reports = await Task.WhenAll(tasks);

        // Optional: inspect results
        foreach (var r in reports)
        {
            Console.WriteLine($"Delivered to {r.TopicPartitionOffset} (key={r.Message.Key})");
        }

        // Ensure everything in local buffers is flushed
        producer.Flush(TimeSpan.FromSeconds(10));
    }

    // Demo
    public static async Task Execute()
    {
        var payloads = Enumerable.Range(1, _numeberMessages).Select(i =>
            (Key: $"order-{i % 50}", Value: $"{{\"orderId\":{i},\"status\":1}}"));

        await ProduceBatchAsync(payloads);
    }
}