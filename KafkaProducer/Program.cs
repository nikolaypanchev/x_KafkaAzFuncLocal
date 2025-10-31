namespace KafkaProducer;

internal class Program
{
    private static async Task Main(string[] args)
    {
        await KafkaSingleProducer.Execute();

        await KafkaBatchProducer.Execute();
    }
}