# Order Status Kafka POC

Node.js 24 service that publishes and consumes messages on the `update-order-status`
Kafka topic, using [`node-rdkafka`](https://github.com/Blizzard/node-rdkafka).

## Run

```bash
docker-compose up --build
```

This starts:
- `kafka` — single-node Kafka broker (KRaft mode, no ZooKeeper), exposed on `localhost:9092`
- `kafka-init` — one-shot job that creates the `update-order-status` topic (3 partitions)
- `app` — Node.js 24 producer + consumer + HTTP API, exposed on `localhost:3000`

## Usage

Publish a batch of order status updates (producer). `orderId` may repeat within
the batch or across requests — each entry is published as its own message,
keyed by `orderId` so Kafka preserves per-order ordering. The request only
resolves once every message in the batch has been acknowledged by the broker
(synchronous send):

```bash
curl -X POST http://localhost:3000/orders/status \
  -H "Content-Type: application/json" \
  -d '[
        {"orderId": "123", "status": "SHIPPED"},
        {"orderId": "123", "status": "DELIVERED"}
      ]'
```

Read the full log of order status messages the app's consumer has observed,
in the order they were consumed (FIFO — offsets are committed one message at
a time, only after it's processed):

```bash
curl http://localhost:3000/orders/status
```

Watch consumer logs directly:

```bash
docker-compose logs -f app
```

## Stop

```bash
docker-compose down
```
