# Toggle README: code walkthrough of order-service and payment-service

A learning guide to the code in `toggle/order-service` and `toggle/payment-service`.
Read it next to the source files. The other two receivers (inventory and notification) are copies of payment
with different names, so once you understand payment you understand all three.

Contents
0. Diagram walkthrough (start here)
1. Spring Boot basics you need first
2. order-service, file by file
3. payment-service, file by file
4. The settings files
5. What happens at startup
6. What happens when you send one order (method by method)
7. Cheat sheets: annotations, methods, config
8. Experiments to prove you understand it

---

## Diagram walkthrough (start here)

Short diagrams first. The detailed explanation of each file follows after them.

### order-service: from the HTTP request to the topic

```
                    ┌────────────────────────────────┐
                    │         Postman / curl         │
                    │          POST /orders          │
                    └────────────────────────────────┘
                                     │
                                     ▼
                    ┌────────────────────────────────┐
                    │        OrderController         │
                    │          placeOrder()          │
                    │    builds OrderPlacedEvent     │
                    └────────────────────────────────┘
                                     │
                                     ▼
                    ┌────────────────────────────────┐
                    │      OrderEventPublisher       │
                    │          (interface)           │
                    └────────────────────────────────┘
                                     │
                 ┌───────────────────┴───────────────────┐
                 ▼                                       ▼
┌────────────────────────────────┐      ┌────────────────────────────────┐
│         OrderProducer          │      │         OrderPublisher         │
│         profile: kafka         │      │        profile: pubsub         │
│                                │      │                                │
│           JsonMapper           │      │           JsonMapper           │
│       event -> JSON text       │      │       event -> JSON text       │
│                                │      │                                │
│      KafkaTemplate.send(       │      │    PubSubTemplate.publish(     │
│       topic, key, json)        │      │          topic, json)          │
└────────────────────────────────┘      └────────────────────────────────┘
                 │                                       │
                 ▼                                       ▼
┌────────────────────────────────┐      ┌────────────────────────────────┐
│          Kafka topic           │      │         Pub/Sub topic          │
│          order-events          │      │          order-events          │
│   partition = hash(orderId)    │      │     copy per subscription      │
└────────────────────────────────┘      └────────────────────────────────┘
```

Only the box under the split exists at runtime. The profile decides which one.

### payment-service: from the topic to `processPayment`

```
   ON KAFKA  (profile kafka)                     ON PUB/SUB  (profile pubsub)

┌──────────────────────────────────┐      ┌──────────────────────────────────┐
│           Kafka topic            │      │           Subscription           │
│           order-events           │      │           payment-sub            │
└──────────────────────────────────┘      └──────────────────────────────────┘
                  │                                         │
                  ▼                                         ▼
┌──────────────────────────────────┐      ┌──────────────────────────────────┐
│          @KafkaListener          │      │        PaymentSubscriber         │
│       Spring polls for you       │      │    subscribe(...) at startup     │
└──────────────────────────────────┘      └──────────────────────────────────┘
                  │                                         │
                  ▼                                         ▼
┌──────────────────────────────────┐      ┌──────────────────────────────────┐
│         PaymentConsumer          │      │     lambda: message -> {...}     │
│       consume(String json)       │      │      runs once per message       │
└──────────────────────────────────┘      └──────────────────────────────────┘
                  │                                         │
                  ▼                                         ▼
┌──────────────────────────────────┐      ┌──────────────────────────────────┐
│       JsonMapper.readValue       │      │       JsonMapper.readValue       │
│        JSON text -> event        │      │        JSON text -> event        │
└──────────────────────────────────┘      └──────────────────────────────────┘
                  │                                         │
                  ▼                                         ▼
┌──────────────────────────────────┐      ┌──────────────────────────────────┐
│          PaymentService          │      │          PaymentService          │
│      processPayment(event)       │      │      processPayment(event)       │
└──────────────────────────────────┘      └──────────────────────────────────┘
                  │                                         │
                  ▼                                         ▼
┌──────────────────────────────────┐      ┌──────────────────────────────────┐
│      Spring commits offset       │      │          message.ack()           │
│       (bookmark moves on)        │      │       (or nack() on error)       │
└──────────────────────────────────┘      └──────────────────────────────────┘
```

`PaymentService` is the same class on both sides. Only the top three boxes differ.

### What each tool does

| Tool | Used where | Purpose |
|---|---|---|
| `JsonMapper` | producer and consumer | `writeValueAsString(obj)`: object to JSON text. `readValue(json, X.class)`: JSON text back to an object |
| `KafkaTemplate.send(topic, key, value)` | `OrderProducer` | Sends one message to Kafka. The key picks the partition |
| `PubSubTemplate.publish(topic, text)` | `OrderPublisher` | Sends one message to Pub/Sub |
| `PubSubTemplate.subscribe(sub, handler)` | `PaymentSubscriber` | Starts receiving messages from a subscription |
| `@KafkaListener` | `PaymentConsumer` | Spring runs the consumer and its poll loop, and calls your method per message |
| `@EventListener(ApplicationReadyEvent)` | `PaymentSubscriber` | Runs a method once, after the app has fully started |
| `@Profile("kafka")` / `("pubsub")` | the broker classes | Create the bean only when that profile is active |
| `@Value("${kafka.topic}")` | producer, consumer | Copies a property from the settings file into the code |
| `message.ack()` / `nack()` | Pub/Sub subscriber | Message done / send it again |

---

## 1. Spring Boot basics you need first

You don't create objects with `new` for most classes. **Spring creates them and connects them.**

| Idea | Meaning | Example here |
|---|---|---|
| **Bean** | An object that Spring creates and manages | `OrderController`, `OrderProducer`, `PaymentService` |
| **Component scanning** | At startup Spring scans your package and finds classes marked `@Component`, `@Service`, `@RestController`, `@Configuration` and turns each into a bean | everything under `com.example.orderservice` |
| **Dependency injection (DI)** | When a bean's constructor asks for other objects, Spring passes in the matching beans | `OrderController(OrderEventPublisher publisher)` |
| **Auto-configuration** | Spring Boot sees libraries on the classpath and your `application.properties`, and creates helper beans for you | `KafkaTemplate`, `PubSubTemplate`, `JsonMapper` |
| **Profile** | A named mode of the app. Classes and property files can be tied to a profile | `kafka` or `pubsub` |

`@SpringBootApplication` on the main class is a shortcut for three things: "this is a configuration class", "turn on
auto-configuration" and "scan this package for components".

**Constructor injection.** When a class has one constructor, Spring calls it and supplies every parameter from the beans
it holds. That's why you never see `new OrderProducer(...)` anywhere.

**A `record`** is a short way to write an immutable data class. `record OrderPlacedEvent(String orderId, ...)`
gives you the fields, a constructor, getters named like the fields (`event.orderId()`), and `equals`/`toString`.

**Logging.** `LoggerFactory.getLogger(...)` gives a logger. `log.info("x {}", value)` prints a line, with `{}`
replaced by the value. This is what produces the lines you see in the Run window.

---

## 2. order-service, file by file

```
toggle/order-service/src/main/java/com/example/orderservice/
├── OrderserviceApplication.java        starts the app
├── controller/OrderController.java     the REST endpoint
├── event/OrderPlacedEvent.java         the message
└── messaging/
    ├── OrderEventPublisher.java        interface: "something that can publish an order event"
    ├── OrderProducer.java              Kafka version      (profile kafka)
    ├── OrderPublisher.java             Pub/Sub version    (profile pubsub)
    └── KafkaTopicConfig.java           creates the Kafka topic with 3 partitions (profile kafka)
```

### 2.1 `OrderserviceApplication.java`

```java
@SpringBootApplication
public class OrderserviceApplication {
	public static void main(String[] args) {
		SpringApplication.run(OrderserviceApplication.class, args);
	}
}
```
- `main` is where Java starts. `SpringApplication.run(...)` boots the whole framework: it reads the properties,
  scans for components, creates the beans, and starts the built-in web server (Tomcat) on port 8081.
- `args` lets you pass things like `--server.port=9000` from the command line.

### 2.2 `OrderPlacedEvent.java` (the message)

```java
public record OrderPlacedEvent(String orderId, String customerId, String item, int quantity, double amount) {}
```
This is the data that goes through the broker. On the way out it is converted to JSON like:
```json
{"orderId":"3f2c...","customerId":"c1","item":"shoes","quantity":2,"amount":50.0}
```
It is a plain object, with no Kafka or Pub/Sub code in it.

### 2.3 `OrderController.java` (the entry point)

```java
@RestController
public class OrderController {

    public record OrderRequest(String customerId, String item, int quantity, double amount) {}

    private final OrderEventPublisher publisher;

    public OrderController(OrderEventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping("/orders")
    public String placeOrder(@RequestBody OrderRequest request) {
        OrderPlacedEvent event = new OrderPlacedEvent(UUID.randomUUID().toString(),
                request.customerId(), request.item(), request.quantity(), request.amount());
        publisher.publish(event);
        return "Order placed: " + event.orderId();
    }
}
```
Line by line:
- `@RestController`: this class handles web requests, and the returned value is sent back as the response body.
- `OrderRequest`: the shape of the JSON a caller sends. It's separate from `OrderPlacedEvent` because the caller
  doesn't supply an `orderId`. We generate it.
- **The constructor** receives an `OrderEventPublisher`. Notice the type is the **interface**, not `OrderProducer` or
  `OrderPublisher`. Spring injects whichever one is active for the current profile. The controller has no idea which broker is used.
- `@PostMapping("/orders")`: this method runs for `POST http://localhost:8081/orders`.
- `@RequestBody OrderRequest request`: Spring reads the JSON body and turns it into an `OrderRequest` object.
- `UUID.randomUUID().toString()`: a unique id like `3f2c9c1e-...`. This becomes the order id, and later the Kafka **key**.
- `publisher.publish(event)`: hands the event to the messaging layer.
- `return "Order placed: ..."`: sent back to Postman with status 200. This happens **right away**. The controller does
  not wait for payment, inventory or notification.

### 2.4 `OrderEventPublisher.java` (the interface, the heart of the toggle)

```java
public interface OrderEventPublisher {
    void publish(OrderPlacedEvent event);
}
```
An interface is a promise: "anything that implements me has a `publish(event)` method." Two classes implement it,
but **only one exists at runtime** because of `@Profile`. This is what lets the controller stay the same for both brokers.

### 2.5 `OrderProducer.java` (Kafka: the **producer**)

```java
@Component
@Profile("kafka")
public class OrderProducer implements OrderEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final String topic;

    public OrderProducer(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper,
                         @Value("${kafka.topic}") String topic) { ... }

    @Override
    public void publish(OrderPlacedEvent event) {
        String json = jsonMapper.writeValueAsString(event);
        kafkaTemplate.send(topic, event.orderId(), json);
        log.info("Produced to topic '{}': {}", topic, json);
    }
}
```
- `@Component`: "make this a bean."
- `@Profile("kafka")`: "only create this bean when the active profile is `kafka`."
- `implements OrderEventPublisher`: this is the Kafka implementation of the promise.
- **`KafkaTemplate<String, String>`**: Spring's tool for sending to Kafka. The two types are the **key** type and
  the **value** type, both `String`. Spring Boot builds it automatically from `spring.kafka.*` settings. Under the
  hood it owns a Kafka `Producer` that keeps a connection to the broker.
- **`JsonMapper`** (Jackson): converts objects to JSON text and back. It also comes pre-built from Spring Boot.
- **`@Value("${kafka.topic}")`**: copies the setting `kafka.topic` from the properties file into this field, so the
  topic name isn't hard-coded.
- `jsonMapper.writeValueAsString(event)`: object to JSON text.
- **`kafkaTemplate.send(topic, key, value)`**: the actual producing. `topic` is `order-events`, `key` is the `orderId`
  and `value` is the JSON.
  - The Kafka client uses the key to choose the partition: `hash(key) % number of partitions`.
  - It is **asynchronous**: the message goes into a buffer and is sent in the background, so the method returns quickly.
  - Our code ignores the result. In a real system you'd check it, to handle a failed send.
- `log.info(...)`: prints `Produced to topic 'order-events': {...}`.

### 2.6 `OrderPublisher.java` (Pub/Sub: the **publisher**)

```java
@Component
@Profile("pubsub")
public class OrderPublisher implements OrderEventPublisher {
    ...
    @Override
    public void publish(OrderPlacedEvent event) {
        String json = jsonMapper.writeValueAsString(event);
        pubSubTemplate.publish(topic, json);
        log.info("Published to topic '{}': {}", topic, json);
    }
}
```
Same shape as the Kafka version, with two differences:
- **`PubSubTemplate`** replaces `KafkaTemplate`. Spring Cloud GCP builds it from `spring.cloud.gcp.project-id` and your
  Google login (the credentials from `gcloud auth application-default login`).
- **`pubSubTemplate.publish(topic, json)`** takes **no key**, because Pub/Sub has no partitions to choose from.
  It returns a handle to the result (the message id), which we ignore. Like Kafka's `send`, it is asynchronous.

### 2.7 `KafkaTopicConfig.java` (Kafka only)

```java
@Configuration
@Profile("kafka")
public class KafkaTopicConfig {
    @Bean
    NewTopic orderEventsTopic(@Value("${kafka.topic}") String name,
                              @Value("${kafka.topic.partitions:3}") int partitions) {
        return TopicBuilder.name(name).partitions(partitions).replicas(1).build();
    }
}
```
- `@Configuration`: a class that defines beans.
- `@Bean`: the method's **return value** becomes a bean. Here it's a `NewTopic`, a description of a topic.
- At startup Spring Kafka's `KafkaAdmin` finds every `NewTopic` bean and asks the broker to create that topic, or add partitions if
  it already exists with fewer.
- `${kafka.topic.partitions:3}`: read the setting, and use `3` if it's missing.
- `replicas(1)`: one copy of the data, because you have one broker.

---

## 3. payment-service, file by file

```
toggle/payment-service/src/main/java/com/example/paymentservice/
├── PaymentserviceApplication.java      starts the app (same as order)
├── event/OrderPlacedEvent.java         its own copy of the message record (same fields)
├── service/PaymentService.java         the real work
└── messaging/
    ├── PaymentConsumer.java            Kafka version     (profile kafka)
    └── PaymentSubscriber.java          Pub/Sub version   (profile pubsub)
```
The two messaging classes are the **only** ones that know about a broker. They receive a message, convert it, and call
`PaymentService`.

### 3.1 `PaymentService.java` (the business logic)

```java
@Service
public class PaymentService {
    public void processPayment(OrderPlacedEvent event) {
        log.info("Charging customer {} amount {} for order {}", event.customerId(), event.amount(), event.orderId());
    }
}
```
- `@Service`: same as `@Component`, but it signals "this holds business logic".
- `processPayment`: for now it only logs. In a real system this would call a payment gateway and save the result.
- It has **no Kafka and no Pub/Sub imports**. That's why one copy serves both brokers.

### 3.2 `PaymentConsumer.java` (Kafka: the **consumer**)

```java
@Component
@Profile("kafka")
public class PaymentConsumer {

    private final JsonMapper jsonMapper;
    private final PaymentService paymentService;

    public PaymentConsumer(JsonMapper jsonMapper, PaymentService paymentService) { ... }

    @KafkaListener(topics = "${kafka.topic}", groupId = "${kafka.consumer.group}")
    public void consume(String json) {
        log.info("Consumed: {}", json);
        paymentService.processPayment(jsonMapper.readValue(json, OrderPlacedEvent.class));
    }
}
```
- **`@KafkaListener`** is the whole consumer in one annotation. At startup Spring Kafka sees it and builds a **listener container**:
  it creates Kafka consumer(s), joins the consumer group, subscribes to the topic, and runs a background loop that
  repeatedly **polls** the broker for new messages.
  - `topics = "${kafka.topic}"`: which topic to read (`order-events`).
  - `groupId = "${kafka.consumer.group}"`: which consumer group, `payment-group`. This is what gives the payment
    service its own copy of every message.
- **`consume(String json)`**: Spring calls this for **every message**, passing the message value. It's a `String` because
  the deserializer in the properties turns the bytes into a String.
- `jsonMapper.readValue(json, OrderPlacedEvent.class)`: JSON text back into an `OrderPlacedEvent` object.
- `paymentService.processPayment(...)`: hands over to the business class.
- **Threads:** `spring.kafka.listener.concurrency=3` makes Spring start 3 containers, so 3 consumer threads,
  each a member of `payment-group`. Kafka gives each one a partition.
- **Offsets:** when `consume` returns normally, Spring commits the offset, which means "payment-group has finished this
  message." If `consume` throws, Spring retries a few times, then logs the error and moves on.
- **Nothing in the code loops or calls `poll()`.** The framework does it.

### 3.3 `PaymentSubscriber.java` (Pub/Sub: the **subscriber**)

```java
@Component
@Profile("pubsub")
public class PaymentSubscriber {
    ...
    @EventListener(ApplicationReadyEvent.class)
    public void startListening() {
        pubSubTemplate.subscribe(subscription, message -> {
            String json = message.getPubsubMessage().getData().toStringUtf8();
            log.info("Received from '{}': {}", subscription, json);
            try {
                paymentService.processPayment(jsonMapper.readValue(json, OrderPlacedEvent.class));
                message.ack();
            } catch (Exception e) {
                log.error("Processing failed, will be redelivered", e);
                message.nack();
            }
        });
        log.info("Listening on subscription '{}'", subscription);
    }
}
```
This one does more by hand than the Kafka version:
- **`@EventListener(ApplicationReadyEvent.class)`**: Spring publishes an internal event when the app has fully started.
  This annotation says "run this method when that event happens." It's the "start listening now" trigger.
  (Do not confuse it with `@KafkaListener`. They're different annotations.)
- **`pubSubTemplate.subscribe(subscriptionName, handler)`**: opens a connection to the **subscription**
  (`payment-sub`) and registers the handler. It returns right away. Messages are then delivered to your handler on
  background threads from Google's client library.
- **`message -> { ... }`** is a lambda: a small unnamed method, called once for each message. `message` is an
  acknowledgeable Pub/Sub message.
- `message.getPubsubMessage().getData()`: the message body as bytes. `.toStringUtf8()` turns the bytes into text.
- `jsonMapper.readValue(...)` and `paymentService.processPayment(...)`: the same two steps as in the Kafka consumer.
- **`message.ack()`**: tells Pub/Sub the message is done. It is removed from `payment-sub`, and won't be sent again.
- **`message.nack()`**: tells Pub/Sub it failed. The message is redelivered soon.
- If neither is called, the message is redelivered after the **ack deadline** (30 seconds on your subscriptions).
- The `try/catch` makes sure a failure leads to a `nack` rather than a lost message.

**Comparison:** Kafka tracks progress with an **offset** that Spring commits for you. Pub/Sub tracks it **per message**,
and your code acks each one.

---

## 4. The settings files

### `application.properties` (same shape in every service)
```properties
spring.application.name=payment-service
server.port=8082
spring.profiles.active=${MESSAGING_PROVIDER:pubsub}
```
`${MESSAGING_PROVIDER:pubsub}` means: use the environment variable `MESSAGING_PROVIDER` if it exists, otherwise `pubsub`.
IntelliJ's **Active profiles** field overrides it. **This single line is the toggle.**

### `application-kafka.properties` (loaded only when the profile is `kafka`)
```properties
spring.kafka.bootstrap-servers=localhost:9092            # where the broker is
spring.kafka.consumer.key-deserializer=...StringDeserializer     # bytes -> String
spring.kafka.consumer.value-deserializer=...StringDeserializer
spring.kafka.consumer.auto-offset-reset=earliest         # a brand-new group starts at the oldest message
kafka.consumer.group=payment-group                       # our own key, used in @KafkaListener
kafka.topic=order-events                                 # our own key
spring.cloud.gcp.pubsub.enabled=false                    # don't start Google Pub/Sub on Kafka runs
spring.cloud.gcp.core.enabled=false
spring.kafka.listener.concurrency=3                      # 3 consumer threads in this service
```
In order-service the Kafka file has `...serializer` instead (object to bytes, for producing) and `kafka.topic.partitions=3`.

### `application-pubsub.properties` (loaded only when the profile is `pubsub`)
```properties
spring.cloud.gcp.project-id=project-e2c849ce-a181-4e40-87b    # your Google Cloud project
gcp.pubsub.subscription=payment-sub                           # our own key, used in @Value
```
(In order-service this has `gcp.pubsub.topic=order-events` instead.)

**Naming tip:** keys that start with `spring.` are read by Spring or its libraries. Keys starting with `kafka.` or `gcp.`
are ours. We read them in code with `@Value`, so we can name them anything.

---

## 5. What happens at startup

```mermaid
sequenceDiagram
    participant J as Java
    participant S as Spring
    participant B as Broker

    J->>S: main() runs SpringApplication.run
    S->>S: read application.properties, pick the profile (kafka or pubsub)
    S->>S: load application-<profile>.properties
    S->>S: scan the package, create beans (only the ones whose @Profile matches)
    S->>S: inject dependencies through constructors
    alt profile = kafka
        S->>B: KafkaAdmin creates the topic with 3 partitions (order-service only)
        S->>B: @KafkaListener containers join the consumer group (receivers)
    else profile = pubsub
        S->>S: wait until the app is fully started
        S->>B: ApplicationReadyEvent triggers PaymentSubscriber.startListening, subscribes to payment-sub
    end
    S->>S: start Tomcat on the port
```

Because the unused broker's classes aren't created, running on Kafka never touches Google, and running on Pub/Sub never
connects to Kafka.

---

## 6. What happens when you send one order (method by method)

```mermaid
sequenceDiagram
    autonumber
    participant P as Postman
    participant C as OrderController.placeOrder
    participant PR as OrderProducer.publish / OrderPublisher.publish
    participant BR as Broker
    participant CO as PaymentConsumer.consume / PaymentSubscriber lambda
    participant PS as PaymentService.processPayment

    P->>C: POST /orders  {customerId, item, quantity, amount}
    C->>C: Spring turns JSON into OrderRequest
    C->>C: new OrderPlacedEvent(random orderId, ...)
    C->>PR: publisher.publish(event)
    PR->>PR: jsonMapper.writeValueAsString(event)
    PR->>BR: Kafka: kafkaTemplate.send(topic, orderId, json)<br/>Pub/Sub: pubSubTemplate.publish(topic, json)
    C-->>P: 200 "Order placed: orderId"
    BR-->>CO: delivers the message (poll or stream)
    CO->>CO: jsonMapper.readValue(json, OrderPlacedEvent.class)
    CO->>PS: processPayment(event)
    PS->>PS: log "Charging customer ..."
    CO->>BR: Kafka: offset committed by Spring<br/>Pub/Sub: message.ack()
```

Steps 1 to 6 happen in order-service. The response in step 7 is sent **before** the receiver has done anything.
Steps 8 to 12 happen in payment-service (and, in parallel, inventory and notification) at any time after the message is stored.

---

## 7. Cheat sheets

### Annotations

| Annotation | Where | What it does |
|---|---|---|
| `@SpringBootApplication` | main class | Turns on component scan and auto-configuration |
| `@RestController` | controller | Class handles web requests, returns data |
| `@PostMapping("/orders")` | method | Run this for POST /orders |
| `@RequestBody` | parameter | Fill the parameter from the JSON body |
| `@Component` / `@Service` | class | Create a bean of this class |
| `@Configuration` | class | Class that defines beans with `@Bean` |
| `@Bean` | method | Return value becomes a bean |
| `@Profile("kafka")` | class | Create the bean only when this profile is active |
| `@Value("${x.y}")` | field or parameter | Copy the property `x.y` into it |
| `@KafkaListener` | method | Spring consumes from Kafka and calls this method per message |
| `@EventListener(ApplicationReadyEvent.class)` | method | Run after the app has fully started |
| `@Override` | method | This method implements or replaces one from a parent or interface |

### Methods and what they do

| Call | Belongs to | Purpose |
|---|---|---|
| `SpringApplication.run(...)` | Spring Boot | Start everything |
| `UUID.randomUUID().toString()` | Java | New unique id |
| `jsonMapper.writeValueAsString(obj)` | Jackson | Object to JSON text |
| `jsonMapper.readValue(json, X.class)` | Jackson | JSON text to object of type X |
| `kafkaTemplate.send(topic, key, value)` | Spring Kafka | Produce a message (async); key picks the partition |
| `pubSubTemplate.publish(topic, text)` | Spring Cloud GCP | Publish a message (async) |
| `pubSubTemplate.subscribe(sub, handler)` | Spring Cloud GCP | Start receiving messages from a subscription |
| `message.ack()` / `message.nack()` | Spring Cloud GCP | Mark done / ask for redelivery |
| `message.getPubsubMessage().getData().toStringUtf8()` | Google client | Message body bytes to text |
| `TopicBuilder.name(..).partitions(..).replicas(..).build()` | Spring Kafka | Describe a topic to create |
| `log.info("... {}", x)` | SLF4J | Print a log line |

### Producer, consumer, publisher, subscriber: who is who in the code

| Role | Kafka term | Pub/Sub term | Class |
|---|---|---|---|
| Sends | Producer | Publisher | `OrderProducer` / `OrderPublisher` |
| Receives | Consumer | Subscriber | `PaymentConsumer` / `PaymentSubscriber` |
| Does the work | n/a | n/a | `PaymentService` |

---

## 8. Experiments to prove you understand it

1. **Follow one order.** Send an order and find, in the logs, `Produced`/`Published` in order-service and
   `Consumed`/`Received` and `Charging customer` in payment-service. Match each line to the code that prints it.
2. **Break the consumer.** In `PaymentService.processPayment`, add `throw new RuntimeException("boom");`, restart payment,
   and send an order.
   - Pub/Sub: you'll see `Processing failed` and the same message coming again and again (nack and redelivery).
   - Kafka: Spring retries a few times, logs the error, then moves on.
   Remove the line afterwards.
3. **Change the key.** In `OrderProducer`, replace `event.orderId()` with the fixed text `"same"`. Send 10 orders on Kafka.
   They'll all land in **one** partition, because the same key always hashes the same way. Undo it afterwards.
4. **Add a log line.** In `OrderController.placeOrder`, log the incoming request. This shows you the order of events.
5. **Prove the interface trick.** Search for `OrderProducer` in `OrderController`. It isn't there. The controller
   only knows `OrderEventPublisher`.
6. **Prove profiles.** Start order-service on `pubsub` and look for the line
   `The following 1 profile is active: "pubsub"`. Then confirm no Kafka connection messages appear.
