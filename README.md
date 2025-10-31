# Azure Function (Kafka trigger) — Local Setup

This package contains:
- **KafkaDemo.Functions** — .NET 8 isolated Azure Function with a Kafka trigger (batch + single message).
- **KafkaProducer** — .NET 8 console app that publishes test messages to the `orders` topic.
- **docker-compose.yml** — spins up a local Kafka broker on `localhost:9092` (PLAINTEXT).

## Prerequisites
- .NET 8 SDK
- Azure Functions Core Tools (v4)
- Docker Desktop

## Run Kafka locally
```bash
docker compose up -d
```

## Restore & build
```bash
# In each project folder run:
dotnet restore
dotnet build
```

## Start the Azure Function
```bash
cd KafkaDemo.Functions
func start
```
The function listens on topic `orders`, consumer group `orders-fn-dev`.

## Send test messages
```bash
cd ../KafkaProducer
dotnet run
```
You should see function logs printing consumed messages.

## Configuration
`KafkaDemo.Functions/local.settings.json` has:
```json
{
  "Values": {
    "Kafka__BrokerList": "localhost:9092",
    "Kafka__Topic": "orders",
    "Kafka__ConsumerGroup": "orders-fn-dev"
  }
}
```
Change the consumer group when you want a "fresh read" from the newest offsets.

## Switch to Azure Event Hubs (Kafka endpoint)
Update `local.settings.json` and the `KafkaTrigger` attribute:
- `Kafka__BrokerList`: `<namespace>.servicebus.windows.net:9093`
- `Kafka__Username`: `$ConnectionString`
- `Kafka__Password`: `<Event Hubs connection string>`
And include in the attribute: `Protocol=SaslSsl`, `AuthenticationMode=Plain`, plus `Username`/`Password`.

## Troubleshooting
- **No job functions found**: Ensure methods are `public`, package `Microsoft.Azure.Functions.Worker.Extensions.Kafka` is installed, and `FUNCTIONS_WORKER_RUNTIME=dotnet-isolated`.
- **Not consuming**: Try a new `Kafka__ConsumerGroup` name to avoid old committed offsets.
- **Connection errors**: Ensure Kafka is running (`docker ps`), and the broker is reachable at `localhost:9092`.
