# Order Events: Kafka vs Google Pub/Sub

A small learning project that shows **event-driven microservices**. One service announces
"an order was placed", and three other services react to it independently, without ever
calling each other directly.

The same system is built **twice**, once on each message broker, so you can compare them:

```
kafka/    order-service  payment-service  inventory-service  notification-service   (Apache Kafka)
pubsub/   order-service  payment-service  inventory-service  notification-service   (Google Cloud Pub/Sub)
```

Later, a toggle will let one codebase switch between the two.

---

## 1. The big picture

```
                                   ┌──────────────────────────┐
                              ┌───►│ payment-service   (8082) │  charges the customer
                              │    └──────────────────────────┘
┌───────────────┐   ORDER   ┌─┴──────┐
│ order-service │ ─ PLACED ►│ TOPIC  │    ┌──────────────────────────┐
│    (8081)     │  event    │ order- ├───►│ inventory-service (8083) │  reduces stock
└───────────────┘           │ events │    └──────────────────────────┘
      ▲                     └─┬──────┘
      │                       │          ┌──────────────────────────┐
  POST /orders                └─────────►│ notification-service     │  sends confirmation
   (you, via curl)                       │          (8084)          │
                                         └──────────────────────────┘
```

This pattern is called **fan-out**: one message in, a separate copy out to every interested service.
The order service doesn't know who is listening, and doesn't wait for anyone. If you add a fifth service
tomorrow, the order service doesn't change at all.

## 2. Vocabulary (the two brokers use different words)

| Idea | Kafka | Google Pub/Sub |
|---|---|---|
| Sends messages | **Producer** | **Publisher** |
| Named channel | **Topic** (`order-events`) | **Topic** (`order-events`) |
| What gives each service its own copy | **Consumer group** (one per service) | **Subscription** (one per service) |
| Receives messages | **Consumer** | **Subscriber** |
| Marks a message as done | Offset is committed automatically | `ack()` (or `nack()` to retry) |
| Message after being read | Stays on disk until retention expires | Removed for that subscription after ack |

> Deep dives with diagrams and code walkthroughs: [docs/KAFKA.md](docs/KAFKA.md) and [docs/PUBSUB.md](docs/PUBSUB.md)

## 3. Who does what

### The message: `OrderPlacedEvent`
A tiny JSON object that travels through the topic:

```json
{ "orderId": "…uuid…", "customerId": "c1", "item": "shoes", "quantity": 2, "amount": 50.0 }
```
Every service has its **own copy** of this class. Microservices don't share code, so each one owns its
view of the message. If the shape changes, all copies must be updated.

### Producers / publishers (the senders): only **order-service**

| | Kafka | Pub/Sub |
|---|---|---|
| Class | `OrderProducer` | `OrderPublisher` |
| Uses | `KafkaTemplate.send(topic, key, json)` | `PubSubTemplate.publish(topic, json)` |
| Sends to | topic `order-events` (key = orderId) | topic `order-events` |

### Consumers / subscribers (the receivers): payment, inventory, notification

| Service | Port | Kafka class (consumer group) | Pub/Sub class (subscription) | What it does (for now: logs) |
|---|---|---|---|---|
| payment | 8082 | `PaymentConsumer` (`payment-group`) | `PaymentSubscriber` (`payment-sub`) | `PaymentService.processPayment` |
| inventory | 8083 | `InventoryConsumer` (`inventory-group`) | `InventorySubscriber` (`inventory-sub`) | `InventoryService.updateStock` |
| notification | 8084 | `NotificationConsumer` (`notification-group`) | `NotificationSubscriber` (`notification-sub`) | `NotificationService.sendConfirmation` |

Because each service has **its own** group/subscription, **every** service gets **every** order.
(If you started two copies of payment-service, they'd share `payment-group`/`payment-sub` and split the
orders between them. That is how you scale one service.)

## 4. Layout of each service

```
<service>/src/main/java/com/example/<service>/
   controller/   OrderController          (order-service only) REST endpoint POST /orders
   event/        OrderPlacedEvent         the message shape
   messaging/    *Producer / *Publisher   (order-service)  <- the ONLY code that knows the broker
                 *Consumer / *Subscriber  (the other 3)    <- the ONLY code that knows the broker
   service/      *Service                 (the other 3) the real work, broker-agnostic
src/main/resources/application.properties   ports, broker address, topic, group/subscription names
```

Rule of thumb: **only the `messaging/` package knows about Kafka or Pub/Sub.** The business classes don't.
That separation is what will make the toggle simple later.

## 5. How the data flows, step by step

1. You call `POST http://localhost:8081/orders` with `{customerId, item, quantity, amount}`.
2. `OrderController` creates an `OrderPlacedEvent` with a random `orderId`.
3. `OrderProducer` / `OrderPublisher` turns it into JSON and sends it to topic `order-events`.
   The order service returns "Order placed: <id>" immediately. It does not wait for the others.
4. The broker keeps the message for each consumer group / subscription.
5. Each of payment, inventory and notification picks up its own copy, converts the JSON back into an
   `OrderPlacedEvent`, and calls its `*Service`, which does the work and logs it.
6. Pub/Sub only: after success the subscriber calls `ack()` so the message isn't redelivered. If it throws,
   `nack()` makes Pub/Sub send it again. Kafka tracks this with offsets automatically.

## 6. Prerequisites

- Java 17 or newer (the projects target 17)
- Maven (or use the included `mvnw` in each service)
- `curl.exe` (included in Windows 10/11)
- For Pub/Sub: your own Google Cloud project and the `gcloud` CLI
- For Kafka: the Kafka `.tgz` download (no Docker needed)

> Run only **one** variant at a time (`kafka/` **or** `pubsub/`). Both use ports 8081 to 8084.

## 7. Run it: Pub/Sub version

**One-time setup in the Google Cloud Console** (Pub/Sub):

1. Create the topic `order-events`.
2. Create three subscriptions on that topic, using the **Pull** delivery type:

   | Subscription | Topic |
   |---|---|
   | `payment-sub` | `order-events` |
   | `inventory-sub` | `order-events` |
   | `notification-sub` | `order-events` |

3. Log in locally so the apps can reach your project (once):
   ```powershell
   gcloud auth application-default login
   ```
4. Put your project id in `application.properties` of **all four** services (`spring.cloud.gcp.project-id`).
   The topic and subscription names are already set.

**Start the services**, each in its own terminal:

```powershell
cd pubsub\payment-service       ; mvn spring-boot:run
cd pubsub\inventory-service     ; mvn spring-boot:run
cd pubsub\notification-service  ; mvn spring-boot:run
cd pubsub\order-service         ; mvn spring-boot:run
```
Start the three receivers first. Each should print `Listening on subscription '…'`.

## 8. Run it: Kafka version

**One-time setup: Kafka broker from the `.tgz`**

1. Download Kafka from https://kafka.apache.org/downloads and extract it (for example to `C:\kafka`).
   On Windows the `.tgz` needs two extractions with 7-Zip (`.tgz` to `.tar` to folder). Keep the path short.
2. Format the storage once (KRaft mode, no ZooKeeper). In `C:\kafka`:
   ```powershell
   bin\windows\kafka-storage.bat random-uuid
   bin\windows\kafka-storage.bat format -t <THE-UUID-FROM-ABOVE> -c config\server.properties --standalone
   ```
   (Exact flags can vary slightly between Kafka versions. Check the quickstart for your version.)
3. Start the broker and **keep that window open**:
   ```powershell
   bin\windows\kafka-server-start.bat config\server.properties
   ```
   It listens on `localhost:9092`, which is what the services are configured for.

**Start the services**, each in its own terminal:

```powershell
cd kafka\payment-service       ; mvn spring-boot:run
cd kafka\inventory-service     ; mvn spring-boot:run
cd kafka\notification-service  ; mvn spring-boot:run
cd kafka\order-service         ; mvn spring-boot:run
```
The topic `order-events` is created automatically the first time something uses it.

## 9. Try it

```powershell
curl.exe -X POST http://localhost:8081/orders -H "Content-Type: application/json" -d "{\"customerId\":\"c1\",\"item\":\"shoes\",\"quantity\":2,\"amount\":50}"
```

Expected result:

- **order-service** console: `Published to topic…` (Pub/Sub) or `Produced to topic…` (Kafka)
- **payment-service**: `Charging customer c1 amount 50.0 for order …`
- **inventory-service**: `Reducing stock of shoes by 2 for order …`
- **notification-service**: `Sending confirmation to customer c1 for order …`

All three should react to that **one** request. Send a few orders and watch them each handle every one.

**Experiments worth trying**

- Stop `notification-service`, send two orders, start it again. It catches up (both brokers hold the messages until it
  reads them). The other two weren't affected.
- Start a second `payment-service` on another port (`--server.port=9082`). Send several orders and watch
  them get split between the two instances, because they share one group/subscription.
- Kafka only: list the groups with
  `bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --list`

## 10. Troubleshooting

| Problem | Likely cause / fix |
|---|---|
| Maven can't resolve `spring-boot-starter-parent 4.2.0` | Your Maven is using a mirror or repository that doesn't have it. Make sure Maven can reach Maven Central. |
| Pub/Sub: `NOT_FOUND: Resource not found (subscription…)` | The subscription doesn't exist, or the name or project id is wrong. |
| Pub/Sub: permission / credentials error | Run `gcloud auth application-default login` and confirm the right project id. |
| Pub/Sub: nothing arrives | Check that the subscription is attached to the `order-events` topic. |
| Kafka: `Connection to node -1 (localhost/…:9092) could not be established` | The broker isn't running. Start it first. |
| Port already in use | A `kafka/` and a `pubsub/` service are running together, or an old run is still open. |
| Kafka consumer sees old messages on first start | Expected. `auto-offset-reset=earliest` makes a new group read from the start. |

## 11. What's next

- A toggle (`messaging.provider=kafka|pubsub`) so one codebase can use either broker, by swapping only the
  producer/publisher and consumer/subscriber classes.
- Real business logic and storage behind the `*Service` classes (currently they just log).

Data and logic are intentionally minimal. The goal is to understand the messaging.
