# Kafka version: how it works

Code: `kafka/order-service`, `kafka/payment-service`, `kafka/inventory-service`, `kafka/notification-service`

---

## 1. What problem Kafka solves here

When an order is placed, three things must happen: take payment, update stock, notify the customer.
Instead of order-service calling three services one by one (slow, and brittle if one is down),
it writes **one event** to Kafka and moves on. Each other service reads that event **on its own time**.

Kafka is best thought of as a **durable, append-only log** that many readers can read independently.

---

## 2. The building blocks (vocabulary)

| Term | Meaning | In this project |
|---|---|---|
| **Broker** | A Kafka server. It stores the data and serves producers and consumers. | One broker you started from the `.tgz` on `localhost:9092` |
| **Topic** | A named log of messages. | `order-events` |
| **Partition** | A topic is split into one or more ordered logs. Each message lives in exactly one partition. | `order-events` has 1 partition by default (see section 5) |
| **Offset** | The position number of a message inside a partition (0, 1, 2, ...). | Each message gets one when written |
| **Producer** | Writes messages to a topic. | `OrderProducer` in order-service |
| **Consumer** | Reads messages from a topic. | `PaymentConsumer`, `InventoryConsumer`, `NotificationConsumer` |
| **Consumer group** | A set of consumers that share the work of a topic. Each group gets its **own full copy** of every message. | `payment-group`, `inventory-group`, `notification-group` |
| **Key** | Optional value sent with a message. Same key always goes to the same partition (keeps order). | The `orderId` |
| **KRaft** | Kafka's built-in cluster coordination. No ZooKeeper needed. | The `format` step you ran |

---

## 3. The big picture

```mermaid
flowchart LR
    client["Client: Postman / curl"] -->|"POST /orders"| order["order-service :8081<br/>OrderController"]
    order --> producer["OrderProducer<br/>KafkaTemplate.send"]
    producer -->|"key=orderId, value=JSON"| topic

    subgraph broker["Kafka broker  localhost:9092"]
        topic[("Topic: order-events<br/>Partition 0<br/>offset 0, 1, 2, 3 ...")]
    end

    topic --> pg["payment-group"]
    topic --> ig["inventory-group"]
    topic --> ng["notification-group"]

    pg --> pay["payment-service :8082<br/>PaymentConsumer"]
    ig --> inv["inventory-service :8083<br/>InventoryConsumer"]
    ng --> notif["notification-service :8084<br/>NotificationConsumer"]
```

Plain-text version:

```
                                  ┌──────────────── Kafka broker (localhost:9092) ───────────────┐
 Postman                          │                                                              │
   │ POST /orders                 │   Topic: order-events                                        │
   ▼                              │   ┌────────────────────────────────────────────┐             │
order-service ──OrderProducer────►│   │ Partition 0:  [0][1][2][3][4] ...  ──► new │             │
   (8081)      key=orderId        │   └────────────────────────────────────────────┘             │
                                  │            ▲               ▲               ▲                 │
                                  └────────────┼───────────────┼───────────────┼─────────────────┘
                                               │ reads         │ reads         │ reads
                                   payment-group     inventory-group     notification-group
                                   (own offset)      (own offset)        (own offset)
                                               │               │               │
                                        payment-service  inventory-service  notification-service
                                          (8082)            (8083)             (8084)
```

Key idea: **messages are not removed when read.** Each consumer group just remembers *how far it has read*
(its offset). Three groups = three independent bookmarks on the same log.

---

## 4. One order, step by step

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (Postman)
    participant O as order-service
    participant K as Kafka (topic order-events)
    participant P as payment-service (payment-group)
    participant I as inventory-service (inventory-group)
    participant N as notification-service (notification-group)

    C->>O: POST /orders {customerId, item, quantity, amount}
    O->>O: build OrderPlacedEvent with random orderId
    O->>K: send(topic, key=orderId, value=JSON)
    K-->>K: append message to partition, assign offset
    O-->>C: 200 "Order placed: id"   (does not wait for consumers)

    par each group reads independently
        K-->>P: poll returns the message
        P->>P: PaymentService.processPayment
    and
        K-->>I: poll returns the message
        I->>I: InventoryService.updateStock
    and
        K-->>N: poll returns the message
        N->>N: NotificationService.sendConfirmation
    end

    P->>K: commit offset for payment-group
    I->>K: commit offset for inventory-group
    N->>K: commit offset for notification-group
```

Important detail: **Kafka consumers pull.** The broker never pushes. Each consumer repeatedly calls
`poll()` ("anything new after my offset?"). Spring Kafka runs that loop for you in the background.

---

## 5. Partitions and consumer groups (the core Kafka idea)

### What a partition is
A topic is split into partitions so it can scale. Each partition is its own ordered log:

```
Topic order-events (3 partitions, example)

Partition 0:  [0] [1] [2] [3] [4] ...
Partition 1:  [0] [1] [2] [3] ...
Partition 2:  [0] [1] [2] ...
```

- **Order is guaranteed only inside one partition**, not across the whole topic.
- The producer picks the partition from the **key**: `hash(key) % number_of_partitions`.
  Same `orderId` always lands in the same partition, so events for one order stay in order.

> **In your project:** the broker auto-creates `order-events` using its default of **1 partition**
> (`num.partitions=1` in `config/server.properties`). That is fine for learning. To experiment with more, see section 9.

### How a consumer group splits the work

Inside one group, each partition is read by **only one** consumer. So with 3 partitions:

```
group payment-group, 1 consumer        group payment-group, 3 consumers
┌──────────────┐                        ┌──────────────┐
│ consumer A   │ ◄── P0, P1, P2         │ consumer A   │ ◄── P0
└──────────────┘                        │ consumer B   │ ◄── P1
                                        │ consumer C   │ ◄── P2
                                        └──────────────┘
```

- More consumers than partitions: the extra ones sit idle.
- A consumer joins, leaves or crashes: Kafka **rebalances** and reassigns the partitions.
- **Different groups never interfere.** `payment-group` and `inventory-group` each get every message.
  That is exactly why all three services react to one order.

### Offsets: how Kafka remembers progress
Each group stores "the next offset I should read" per partition in an internal topic (`__consumer_offsets`).
That is why a stopped consumer resumes where it left off, and why a brand-new group (no offset yet) starts
according to `auto-offset-reset=earliest` (from the beginning of the topic).

```
Partition 0:   [0] [1] [2] [3] [4] [5]
                         ▲           ▲
        notification-group's offset  payment-group's offset
        (stopped at 3, still catching up)   (has read up to 5)
```

---

## 6. The code, file by file

### order-service (the producer side)

```
kafka/order-service/src/main/java/com/example/orderservice/
├── controller/OrderController.java     REST endpoint
├── event/OrderPlacedEvent.java         the message shape
└── messaging/OrderProducer.java        the ONLY class that talks to Kafka
```

**`OrderPlacedEvent`**: the message payload, a plain Java record:
```java
public record OrderPlacedEvent(String orderId, String customerId, String item, int quantity, double amount) {}
```

**`OrderController`**: receives `POST /orders`, creates the event, and hands it to the producer:
```java
@PostMapping("/orders")
public String placeOrder(@RequestBody OrderRequest request) {
    OrderPlacedEvent event = new OrderPlacedEvent(UUID.randomUUID().toString(), ...);
    producer.send(event);
    return "Order placed: " + event.orderId();
}
```
It returns immediately. It does not wait for payment, inventory or notification.

**`OrderProducer`**: the **producer**. It turns the event into JSON and sends it:
```java
String json = jsonMapper.writeValueAsString(event);   // object -> JSON text
kafkaTemplate.send(topic, event.orderId(), json);      // topic, KEY, VALUE
```
- `KafkaTemplate` is Spring's helper for producing. It is created automatically from the properties.
- The **key** is `orderId`, so one order's events always go to the same partition.
- `send(...)` is asynchronous: it queues the message and returns. The Kafka client batches and sends it in the background.

**`application.properties`** (order-service):
```properties
spring.kafka.bootstrap-servers=localhost:9092        # where the broker is
spring.kafka.producer.key-serializer=...StringSerializer
spring.kafka.producer.value-serializer=...StringSerializer   # we send JSON as a String
kafka.topic=order-events                              # our own key, read with @Value
```
A *serializer* converts a Java object into bytes for the wire. We keep it simple: both key and value are Strings
(the value is JSON we created ourselves).

### payment / inventory / notification (the consumer side)

All three have the **same shape**. Only the names and the business action differ.

```
kafka/payment-service/src/main/java/com/example/paymentservice/
├── event/OrderPlacedEvent.java         its own copy of the message shape
├── messaging/PaymentConsumer.java      the ONLY class that talks to Kafka
└── service/PaymentService.java         the real work (knows nothing about Kafka)
```

**`PaymentConsumer`**: the **consumer**:
```java
@KafkaListener(topics = "${kafka.topic}", groupId = "${kafka.consumer.group}")
public void consume(String json) {
    log.info("Consumed: {}", json);
    paymentService.processPayment(jsonMapper.readValue(json, OrderPlacedEvent.class));
}
```
- `@KafkaListener` tells Spring: "run a background loop that polls this topic and call this method for each message."
- `groupId` is what makes this service its own consumer group. `payment-group` here, `inventory-group` in inventory, and so on.
- The method receives the raw JSON `String`, converts it back into `OrderPlacedEvent`, and passes it to the business class.

**`PaymentService`**: the actual work (right now it just logs):
```java
public void processPayment(OrderPlacedEvent event) {
    log.info("Charging customer {} amount {} for order {}", ...);
}
```
It has no Kafka imports at all. That separation is on purpose: it's what will make the toggle between Kafka and Pub/Sub easy.

**`application.properties`** (payment-service):
```properties
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.consumer.key-deserializer=...StringDeserializer
spring.kafka.consumer.value-deserializer=...StringDeserializer   # bytes -> String
spring.kafka.consumer.auto-offset-reset=earliest   # a NEW group starts from the beginning
kafka.topic=order-events
kafka.consumer.group=payment-group                 # makes this service its own consumer group
```

### What Spring does for you (not visible in the code)
- Creates the Kafka client, connects to the broker, joins the consumer group.
- Runs the poll loop in a background thread.
- Commits the offset after your listener method returns successfully (so a crash mid-processing means the message is delivered again).
- If your method throws, Spring Kafka retries a few times, then logs the failure and moves on.

---

## 7. Delivery guarantees (what to expect)

- **At-least-once:** if a service crashes after processing but before the offset is committed, it will see that message again on restart. In real systems, make handlers **idempotent** (safe to run twice).
- **Ordering:** guaranteed per partition (and so per `orderId`), not across the whole topic.
- **Durability:** messages stay on disk for the retention period (7 days by default), whether or not anyone read them.
- **Replay:** you can re-read old data (new group with `earliest`, or `--from-beginning`). This is a big difference from Pub/Sub.

---

## 8. Running it (summary)

1. Start the broker: `bin\windows\kafka-server-start.bat config\server.properties` (after the one-time `format`).
2. Start services in order: **payment → inventory → notification → order**. Look for `partitions assigned`.
3. `POST http://localhost:8081/orders` with `{"customerId":"c1","item":"shoes","quantity":2,"amount":50}`.
4. Each of the three consumer consoles logs `Consumed:` and its own action.

---

## 9. Experiments to see the concepts for real

Run these in PowerShell inside `D:\Projects\kafka_2.13-4.3.2`.

**See the topic and its partitions**
```powershell
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --describe --topic order-events
```
Shows `PartitionCount`, which broker leads each partition, and replicas.

**See each group's progress (offsets and lag)**
```powershell
bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group payment-group
```
`CURRENT-OFFSET` is the group's bookmark, `LOG-END-OFFSET` is the newest message, `LAG` is how far behind it is.

**Read the raw messages**
```powershell
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic order-events --from-beginning --property print.key=true
```

**Try 3 partitions** (stop the services, delete the topic, recreate it, restart):
```powershell
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --delete --topic order-events
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic order-events --partitions 3 --replication-factor 1
```
Send several orders, then `--describe --group payment-group`. You'll see offsets spread across partitions 0 to 2.
Then run a second payment-service on another port. The partitions get split between the two instances.

**Catch-up test:** stop notification-service, send two orders, restart it. It consumes the two it missed.

---

## 10. Glossary of the config you saw

| Property | What it does |
|---|---|
| `spring.kafka.bootstrap-servers` | First broker address(es) to connect to |
| `...key-serializer` / `...value-serializer` | How to turn key / value into bytes when producing |
| `...key-deserializer` / `...value-deserializer` | How to turn bytes back into Strings when consuming |
| `auto-offset-reset=earliest` | What a group with no saved offset does: start from the oldest message |
| `groupId` in `@KafkaListener` | The consumer group name |
| `kafka.topic`, `kafka.consumer.group` | Our own settings, read in code with `@Value` / placeholders |
