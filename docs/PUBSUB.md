# Google Pub/Sub version: how it works

Code: `pubsub/order-service`, `pubsub/payment-service`, `pubsub/inventory-service`, `pubsub/notification-service`

---

## 1. What problem Pub/Sub solves here

Same problem as the Kafka version: when an order is placed, payment, inventory and notification must all react,
without order-service calling each of them. order-service **publishes one message**, and Google's service delivers a copy
to every interested service.

Unlike Kafka, there is **no broker for you to run**. Pub/Sub is a **fully managed cloud service**. You create a topic and
subscriptions in the console, and Google handles servers, scaling and storage.

---

## 2. The building blocks (vocabulary)

| Term | Meaning | In this project |
|---|---|---|
| **Topic** | Named channel that publishers send messages to. | `order-events` |
| **Publisher** | Sends messages to a topic. | `OrderPublisher` in order-service |
| **Subscription** | A named, durable "inbox" attached to a topic. **Each subscription gets its own copy of every message.** | `payment-sub`, `inventory-sub`, `notification-sub` |
| **Subscriber** | Reads messages from a subscription. | `PaymentSubscriber`, `InventorySubscriber`, `NotificationSubscriber` |
| **Ack** | Subscriber tells Pub/Sub "I processed this, delete it from my subscription." | `message.ack()` |
| **Nack** | Subscriber says "I failed, send it again." | `message.nack()` |
| **Ack deadline** | Time a subscriber has to ack before Pub/Sub assumes it failed and redelivers. | 30 seconds on your subscriptions |
| **Retention** | How long an unacked message is kept. | 7 days on your subscriptions |
| **Pull subscription** | The subscriber asks Pub/Sub for messages (instead of Pub/Sub calling a URL). | Delivery type **Pull** |
| **Project id** | Your Google Cloud project that owns all of this. | `spring.cloud.gcp.project-id` |

There are **no partitions or offsets** that you manage. Google splits and scales the work internally, and tracks
delivery per message (via acks) rather than by position.

---

## 3. The big picture

```mermaid
flowchart LR
    client["Client: Postman / curl"] -->|"POST /orders"| order["order-service :8081<br/>OrderController"]
    order --> pub["OrderPublisher<br/>PubSubTemplate.publish"]
    pub -->|"JSON message"| topic

    subgraph gcp["Google Cloud Pub/Sub  (your project)"]
        topic(["Topic: order-events"])
        topic --> s1[("payment-sub")]
        topic --> s2[("inventory-sub")]
        topic --> s3[("notification-sub")]
    end

    s1 --> pay["payment-service :8082<br/>PaymentSubscriber"]
    s2 --> inv["inventory-service :8083<br/>InventorySubscriber"]
    s3 --> notif["notification-service :8084<br/>NotificationSubscriber"]
```

Plain-text version:

```
 Postman
   |  POST /orders
   v
order-service (8081)
   |  OrderPublisher
   v
+----------------------- Google Cloud Pub/Sub -----------------------+
|                                                                    |
|   Topic: order-events                                              |
|      |-- copy --> [ payment-sub ]       --> payment-service      (8082)
|      |-- copy --> [ inventory-sub ]     --> inventory-service    (8083)
|      '-- copy --> [ notification-sub ]  --> notification-service (8084)
|                                                                    |
+--------------------------------------------------------------------+
```

Key idea: a **topic is just the entry point**. Messages are really *stored in the subscriptions*.
Publishing to a topic with 3 subscriptions creates 3 stored copies, one per subscription.
A subscription created **after** a message was published does **not** receive it.

---

## 4. One order, step by step

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (Postman)
    participant O as order-service
    participant T as Pub/Sub topic order-events
    participant P as payment-sub / payment-service
    participant I as inventory-sub / inventory-service
    participant N as notification-sub / notification-service

    C->>O: POST /orders {customerId, item, quantity, amount}
    O->>O: build OrderPlacedEvent with random orderId
    O->>T: publish(JSON)
    T-->>T: store one copy in each subscription
    O-->>C: 200 "Order placed: id"   (does not wait for subscribers)

    par each subscription delivers independently
        T-->>P: deliver message
        P->>P: PaymentService.processPayment
        P->>T: ack()
    and
        T-->>I: deliver message
        I->>I: InventoryService.updateStock
        I->>T: ack()
    and
        T-->>N: deliver message
        N->>N: NotificationService.sendConfirmation
        N->>T: ack()
    end
```

### What happens if something fails

```mermaid
flowchart TD
    D["Message delivered to a subscriber"] --> W{"Handler finished OK?"}
    W -->|"yes"| A["message.ack()<br/>Pub/Sub removes it from THIS subscription"]
    W -->|"exception"| N["message.nack()<br/>Pub/Sub redelivers soon"]
    W -->|"no reply within 30s"| R["Ack deadline expires<br/>Pub/Sub redelivers"]
    N --> D
    R --> D
```

This is **at-least-once** delivery: a message can arrive more than once, so real handlers should be idempotent.
One subscription failing does not affect the other two.

---

## 5. How scaling and offline behavior work

**Several instances of one service share one subscription** and split the messages:

```
payment-sub ──► payment-service instance A   (gets some messages)
            └─► payment-service instance B   (gets the others)
```
Each message goes to only one instance of that subscription (this is Pub/Sub's version of a "consumer group").

**A service that is offline**: its subscription keeps collecting messages (up to 7 days). When the service starts,
it receives the backlog. Stopping `notification-service` does not affect payment or inventory.

**Different subscriptions never interfere**: that is the fan-out.

---

## 6. The code, file by file

### order-service (the publisher side)

```
pubsub/order-service/src/main/java/com/example/orderservice/
├── controller/OrderController.java     REST endpoint
├── event/OrderPlacedEvent.java         the message shape
└── messaging/OrderPublisher.java       the ONLY class that talks to Pub/Sub
```

**`OrderPlacedEvent`**: the message payload, a plain Java record:
```java
public record OrderPlacedEvent(String orderId, String customerId, String item, int quantity, double amount) {}
```

**`OrderController`**: receives `POST /orders`, creates the event, hands it to the publisher:
```java
@PostMapping("/orders")
public String placeOrder(@RequestBody OrderRequest request) {
    OrderPlacedEvent event = new OrderPlacedEvent(UUID.randomUUID().toString(), ...);
    publisher.publish(event);
    return "Order placed: " + event.orderId();
}
```
It returns immediately. It does not wait for payment, inventory or notification.

**`OrderPublisher`**: the **publisher**:
```java
String json = jsonMapper.writeValueAsString(event);   // object -> JSON text
pubSubTemplate.publish(topic, json);                   // send to topic order-events
```
`PubSubTemplate` is Spring Cloud GCP's helper. Spring creates it automatically from your project id and Google login.

**`application.properties`** (order-service):
```properties
spring.cloud.gcp.project-id=project-e2c849ce-a181-4e40-87b   # your Google Cloud project
gcp.pubsub.topic=order-events                                  # our own key, read with @Value
```

### payment / inventory / notification (the subscriber side)

All three have the **same shape**; only the names and the business action differ.

```
pubsub/payment-service/src/main/java/com/example/paymentservice/
├── event/OrderPlacedEvent.java         its own copy of the message shape
├── messaging/PaymentSubscriber.java    the ONLY class that talks to Pub/Sub
└── service/PaymentService.java         the real work (knows nothing about Pub/Sub)
```

**`PaymentSubscriber`**: the **subscriber**:
```java
@EventListener(ApplicationReadyEvent.class)
public void startListening() {
    pubSubTemplate.subscribe(subscription, message -> {
        String json = message.getPubsubMessage().getData().toStringUtf8();
        try {
            paymentService.processPayment(jsonMapper.readValue(json, OrderPlacedEvent.class));
            message.ack();     // success: don't send it again
        } catch (Exception e) {
            message.nack();    // failure: send it again later
        }
    });
}
```
- `@EventListener(ApplicationReadyEvent.class)` means "run this when the app has fully started", so the subscriber starts listening at that moment.
- `pubSubTemplate.subscribe(name, handler)` opens a long-lived connection to your **subscription** (`payment-sub`) and calls the handler for every message. Messages are **delivered to you** over a streaming connection, unlike Kafka's explicit poll loop.
- The handler reads the bytes, turns them into text and then into `OrderPlacedEvent`, calls the business method, and then **acks**.
- Ack is **manual** here. If you never ack or nack, Pub/Sub redelivers after the 30 s deadline.

**`PaymentService`**: the actual work (currently logs):
```java
public void processPayment(OrderPlacedEvent event) {
    log.info("Charging customer {} amount {} for order {}", ...);
}
```
No Pub/Sub imports. The same separation as in the Kafka version.

**`application.properties`** (payment-service):
```properties
spring.cloud.gcp.project-id=project-e2c849ce-a181-4e40-87b
gcp.pubsub.subscription=payment-sub     # THIS service's own subscription
```
The subscription name is the only thing that makes it "the payment one". inventory uses `inventory-sub`, notification uses `notification-sub`.

### How the app is allowed in to Google Cloud
You ran `gcloud auth application-default login`. That saved credentials on your machine. The Spring Cloud GCP library
finds them automatically (Application Default Credentials), so the code contains no passwords or keys.

---

## 7. Delivery guarantees (what to expect)

- **At-least-once:** duplicates are possible (a failed ack, or a slow handler). Make handlers idempotent.
- **No guaranteed order** by default (message ordering is "Disabled" on your subscriptions; ordering keys can enable it).
- **Retention:** an unacked message is kept for 7 days. **Once acked, it is gone from that subscription.**
- **No replay by default:** to re-read old messages you would need features like *seek / snapshots*, which are off here.

---

## 8. Running it (summary)

1. In the Google Cloud Console: topic `order-events` + pull subscriptions `payment-sub`, `inventory-sub`, `notification-sub` attached to it.
2. `gcloud auth application-default login` on the machine you run from.
3. Start services: **payment → inventory → notification → order**. Look for `Listening on subscription '...'`.
4. `POST http://localhost:8081/orders` with `{"customerId":"c1","item":"shoes","quantity":2,"amount":50}`.
5. Each receiver logs `Received from '...-sub'` and its own action.

---

## 9. Experiments to see the concepts for real

- **Offline catch-up:** stop notification-service, send two orders, then start it again. In the console, **Subscriptions → notification-sub → Metrics** shows "Unacked messages" rising to 2 then dropping to 0.
- **See messages without a service:** in the console, open a subscription, use **Pull**, and read a message by hand. Note: if you don't ack, it comes back again.
- **Competing instances:** start a second payment-service on another port (`--server.port=9082`). Orders are split between the two, since both use `payment-sub`.
- **Failure and redelivery:** make `PaymentService.processPayment` throw an exception. You'll see `nack` and the same message arriving again and again. Notification and inventory are unaffected.
- **New subscription starts empty:** create a fourth subscription now. It only receives orders sent *after* it was created.

---

## 10. Glossary of the config you saw

| Setting | What it does |
|---|---|
| `spring.cloud.gcp.project-id` | Which Google Cloud project to use |
| `gcp.pubsub.topic` | Our own key: topic the publisher sends to |
| `gcp.pubsub.subscription` | Our own key: subscription this service listens on |
| Delivery type: Pull | The subscriber connects and asks for messages |
| Ack deadline (30 s) | Time to ack before Pub/Sub redelivers |
| Retention (7 days) | How long unacked messages are kept |

---

## 11. Pub/Sub vs Kafka at a glance

| | Kafka | Pub/Sub |
|---|---|---|
| Who runs it | You (the broker on your machine) | Google (managed) |
| Message after reading | Stays on disk until retention expires | Removed from the subscription once acked |
| One copy per service via | Consumer group | Subscription |
| Tracks progress with | Offset per partition | Ack per message |
| Partitions | Yes, you see and choose them | Hidden, handled by Google |
| Replay old messages | Easy (reset or new group) | Hard (needs seek / snapshots) |
| Ordering | Per partition (same key) | Off unless you use ordering keys |
| Delivery to the app | Consumer polls | Streamed to the subscriber |
