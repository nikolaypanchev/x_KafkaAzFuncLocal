using Confluent.Kafka;
using Confluent.Kafka.Admin;
using System.Text;
using System.Text.Json;

internal class KafkaSingleProducer
{
    internal static async Task Execute()
    {
        Console.WriteLine($"Execute: {nameof(KafkaSingleProducer)}");

        const string topicName = "ordersSingle";
        const int numPartitions = 3;
        const short replicationFactor = 1;  // for local setups; use 3+ in production

        var config = new ProducerConfig
        {
            BootstrapServers = "127.0.0.1:9092",
            Acks = Acks.All,
            EnableIdempotence = true,
            ClientId = "orders-producer"
        };

        // 🧩 Step 1: Ensure the topic exists (create if not)
        await EnsureTopicExistsAsync(config.BootstrapServers, topicName, numPartitions, replicationFactor);

        // 🧩 Step 2: Produce messages to different partitions
        using var producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => Console.WriteLine($"❌ Error: {e.Reason}"))
            .Build();

        for (int i = 1; i <= 5; i++)
        {
            var key = $"order-{i}";
            //var value = $"{{\"orderId\":{i},\"status\":\"Created\"}}";

            Status msgStatus = i <= 3 ? Status.Created : Status.Declined;
            Message message1 = new Message(i, msgStatus);
            string msgJson = JsonSerializer.Serialize(message1);

            var partition = new Partition(i % numPartitions);  // distribute messages across partitions

            var headers = new Headers
            {
                { "source", Encoding.UTF8.GetBytes("order-service") },
                { "event-type", Encoding.UTF8.GetBytes("order-created") },
                { "trace-id", Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) }
            };

            var message = new Message<string, string>
            {
                Key = key,
                Value = msgJson,
                Headers = headers
            };

            var result = await producer.ProduceAsync(
                new TopicPartition(topicName, partition),
                message
            );

            Console.WriteLine($"✅ Sent {msgJson} → {result.TopicPartitionOffset}");
        }

        producer.Flush(TimeSpan.FromSeconds(5));
        Console.WriteLine("✅ All messages sent!");
    }

    // Helper: Create topic if missing
    private static async Task EnsureTopicExistsAsync(string bootstrapServers, string topicName, int numPartitions, short replicationFactor)
    {
        var adminConfig = new AdminClientConfig { BootstrapServers = bootstrapServers };
        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        try
        {
            var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(5));
            bool exists = metadata.Topics.Exists(t => t.Topic == topicName && !t.Error.IsError);

            if (exists)
            {
                Console.WriteLine($"ℹ️ Topic '{topicName}' already exists.");
                return;
            }

            Console.WriteLine($"🛠️ Creating topic '{topicName}' with {numPartitions} partitions...");
            await adminClient.CreateTopicsAsync(new TopicSpecification[]
            {
                new TopicSpecification
                {
                    Name = topicName,
                    NumPartitions = numPartitions,
                    ReplicationFactor = replicationFactor
                }
            });

            Console.WriteLine($"✅ Topic '{topicName}' created.");
        }
        catch (CreateTopicsException e)
        {
            if (e.Results[0].Error.Code == ErrorCode.TopicAlreadyExists)
                Console.WriteLine($"ℹ️ Topic '{topicName}' already exists.");
            else
                Console.WriteLine($"❌ Failed to create topic '{topicName}': {e.Results[0].Error.Reason}");
        }
    }
}

public record Message(int orderId, Status status);

public enum Status
{
    Created,
    Declined
}