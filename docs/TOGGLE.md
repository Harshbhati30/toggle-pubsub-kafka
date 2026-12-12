# The toggle: one codebase, Kafka or Pub/Sub

Code: `toggle/order-service`, `toggle/payment-service`, `toggle/inventory-service`, `toggle/notification-service`

The `kafka/` and `pubsub/` folders stay as the separate reference versions. `toggle/` merges them.

---

## 1. The switch

One value picks the broker for the whole run: the **Spring profile**.

| Profile | Broker | Needs running |
|---|---|---|
| `pubsub` (default) | Google Cloud Pub/Sub | `gcloud auth application-default login`, topic and subscriptions in your project |
| `kafka` | Apache Kafka | the Kafka broker on `localhost:9092` |

Every service reads it from `application.properties`:
```properties
spring.profiles.active=${MESSAGING_PROVIDER:pubsub}
```
So it means: use the env var `MESSAGING_PROVIDER` if set, otherwise `pubsub`.

**Ways to set it**
- **IntelliJ:** Run → Edit Configurations → pick the service → **Active profiles** field → type `kafka` or `pubsub`. Do it on all four.
- **Environment variable:** `MESSAGING_PROVIDER=kafka` on the run configuration.
- **Terminal:** `mvn spring-boot:run "-Dspring-boot.run.profiles=kafka"`

> **All four services must use the same broker.** If order publishes to Kafka and payment listens on Pub/Sub,
> nothing arrives. Switching needs a restart of all four.

---

## 2. How it works

```mermaid
flowchart TD
    ctrl["OrderController"] --> iface["OrderEventPublisher<br/>(interface)"]
    iface -->|"profile = kafka"| prod["OrderProducer<br/>KafkaTemplate"]
    iface -->|"profile = pubsub"| pub["OrderPublisher<br/>PubSubTemplate"]
    prod --> kafka[("Kafka topic<br/>order-events")]
    pub --> pubsub[("Pub/Sub topic<br/>order-events")]

    kafka --> kc["PaymentConsumer / InventoryConsumer / NotificationConsumer<br/>(profile = kafka)"]
    pubsub --> ps["PaymentSubscriber / InventorySubscriber / NotificationSubscriber<br/>(profile = pubsub)"]

    kc --> svc["PaymentService / InventoryService / NotificationService<br/>(same code for both brokers)"]
    ps --> svc
```

Each broker-facing class is marked with `@Profile`:

| Service | `@Profile("kafka")` | `@Profile("pubsub")` |
|---|---|---|
| order | `OrderProducer` | `OrderPublisher` |
| payment | `PaymentConsumer` | `PaymentSubscriber` |
| inventory | `InventoryConsumer` | `InventorySubscriber` |
| notification | `NotificationConsumer` | `NotificationSubscriber` |

Spring only creates the beans whose profile is active. With profile `kafka`, the Pub/Sub classes **do not exist** at runtime, and the reverse.

**The only new abstraction** is in order-service:
```java
public interface OrderEventPublisher {
    void publish(OrderPlacedEvent event);
}
```
`OrderController` depends on this interface. Whichever of `OrderProducer` or `OrderPublisher` is active gets injected.

**What did not change:** `OrderPlacedEvent`, the controller logic, and the `*Service` classes
(`PaymentService`, `InventoryService`, `NotificationService`). They never knew about brokers.

---

## 3. Settings per profile

```
src/main/resources/
├── application.properties          name, port, and the toggle line
├── application-kafka.properties    loaded only when profile = kafka
└── application-pubsub.properties   loaded only when profile = pubsub
```

`application-kafka.properties` (example: payment-service):
```properties
spring.kafka.bootstrap-servers=localhost:9092
...deserializers, auto-offset-reset=earliest...
kafka.consumer.group=payment-group
kafka.topic=order-events
spring.cloud.gcp.pubsub.enabled=false     # keep Google quiet, no credentials needed
spring.cloud.gcp.core.enabled=false
```

`application-pubsub.properties`:
```properties
spring.cloud.gcp.project-id=project-e2c849ce-a181-4e40-87b
gcp.pubsub.subscription=payment-sub
```

Both libraries are in every `pom.xml`, so either broker can be chosen at runtime. The disabled flags stop
Pub/Sub from asking for Google credentials when you run on Kafka.

---

## 3b. Partitions (Kafka profile only)

`toggle/order-service` has `KafkaTopicConfig` (active only on profile `kafka`). It declares the topic
`order-events` with the partition count from `kafka.topic.partitions` (default 3, set in `application-kafka.properties`).
On startup Spring creates the topic, or adds partitions if it already exists with fewer. Kafka can only
**increase** partitions. Pub/Sub has no partitions, so this does nothing on the `pubsub` profile.

After the partition count changes, restart the consumer services so their consumer groups pick up the new partitions.
Check with: `bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --describe --topic order-events`

## 4. How to test the toggle

1. **Pub/Sub round:** start the four services with profile `pubsub` (the default), in order payment, inventory, notification, order.
   Send an order. All three receivers log `Received from '...-sub'`.
2. Stop all four.
3. **Kafka round:** start the Kafka broker, then the four services with profile `kafka`.
   Send the same order. All three receivers log `Consumed: ...`.

Same request, same business actions, different broker. The order-service log line shows which one was used:
`Published to topic ...` (Pub/Sub) or `Produced to topic ...` (Kafka).

---

## 5. Why this design

- **Broker code is isolated.** Only the six adapter classes know a broker exists.
- **No `if (kafka)` anywhere** in business code.
- **Adding a third broker later** (RabbitMQ, say) means one new adapter per service and one new profile.

## 6. Limits

- Same broker for all four services in a run.
- No live switching. Restart to change.
- Kafka and Pub/Sub don't share data. Orders sent on one are not visible on the other.
