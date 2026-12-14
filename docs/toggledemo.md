# Kafka and Pub/Sub with a Toggle: demo and presentation

**One codebase. One setting. Either broker.**

Keep this open while presenting and follow it top to bottom. Each section has a diagram, a few short points to say, and what to show.

| # | Section | Show on screen | Time |
|---|---|---|---|
| 1 | Why messaging | this doc | 2 min |
| 2 | What we built | this doc | 2 min |
| 3 | Messaging basics | this doc | 3 min |
| 4 | Kafka: how it works | this doc | 4 min |
| 5 | Pub/Sub: how it works | this doc | 2 min |
| 6 | The toggle: design | this doc + 4 files in IntelliJ | 4 min |
| 7 | Annotations used in the code | this doc + IntelliJ | 4 min |
| 8 | Properties, serialization, key and value | this doc + `application*.properties` | 4 min |
| 9 | How one order flows (sequence) | this doc | 3 min |
| 10 | **Live demo** | IntelliJ, Postman, 4 log windows | 8 min |
| 11 | Kafka deep dive: partitions, key, offsets | this doc + PowerShell | 5 min |
| 12 | When things fail: stuck and bad messages | this doc + consoles | 4 min |
| 13 | Kafka vs Pub/Sub: pros, cons, when to use | this doc | 4 min |
| 14 | Limits and next steps | this doc | 1 min |
| 15 | Summary | this doc | 1 min |

**The one sentence to land:** *our business code does not know which broker it uses; switching is one setting.*

---

## 1. Why messaging

An order is placed. Three things must happen: **take payment**, **reduce stock**, **send a confirmation**.

```
BEFORE: direct calls                       AFTER: events

order-service ──► payment-service           order-service ──► [ topic ] ──► payment-service
              ──► inventory-service                           "order placed" ──► inventory-service
              ──► notification-service                                      ──► notification-service

sender knows every receiver                 sender knows only the topic
one slow service slows the order            receivers work at their own pace
new receiver = change the sender            new receiver = just subscribe
```

**Say:**
- With direct calls, the order service depends on every receiver
- With events, it announces "order placed" and moves on

---

## 2. What we built

```
                                 ┌──► payment-service        :8082   charges the customer
order-service ──► order-events ──┼──► inventory-service      :8083   reduces stock
                                 └──► notification-service   :8084   sends confirmation
   :8081           (the topic)
```

| Service | Port | Does |
|---|---|---|
| order-service | 8081 | Takes `POST /orders`, publishes the event |
| payment-service | 8082 | Charges the customer |
| inventory-service | 8083 | Reduces stock |
| notification-service | 8084 | Sends confirmation |

**Say:**
- One message in, **each receiver gets its own copy**: this is **fan-out**
- The same system is built on **Kafka** and **Google Pub/Sub**
- A **toggle** picks which one is used

---

## 3. Messaging basics

```
Producer  ──►  [ BROKER:  Topic ]  ──►  Consumer
 sends          stores and routes        receives
 messages       the messages             messages
```

| Term | Meaning |
|---|---|
| **Message / event** | Small piece of JSON describing something that happened ("order placed") |
| **Topic** | Named channel messages are sent to (`order-events`) |
| **Producer / Publisher** | The service that sends messages |
| **Consumer / Subscriber** | A service that receives messages |
| **Broker** | The server that stores and delivers messages. Kafka: we run it. Pub/Sub: Google runs it |
| **Partition** *(Kafka)* | A topic is split into ordered lanes; more partitions allow more consumers in parallel |
| **Offset** *(Kafka)* | A message's position number in its partition |
| **Consumer group** *(Kafka)* | The consumers of one service; each group gets every message |
| **Subscription** *(Pub/Sub)* | A named inbox on a topic; each one gets every message |
| **Acknowledgement (ack)** *(Pub/Sub)* | "Processed, remove it." Without it the message is redelivered |

| | Kafka | Pub/Sub |
|---|---|---|
| Sender | Producer | Publisher |
| Receiver | Consumer | Subscriber |
| Copy per service via | Consumer group | Subscription |
| Who runs it | We do | Google |
| After a message is read | Stays on disk until retention ends | Removed from that subscription once acked |
| Progress tracked by | Offset per partition | Ack per message |

---

## 4. Kafka: how it works

```
Topic: order-events (3 partitions)            Consumer groups (each reads everything)

  P0:  [0][1][2][3][4] ──►                     payment-group        C1  C2  C3
  P1:  [0][1][2][3]    ──►                     inventory-group      C1  C2  C3
  P2:  [0][1][2][3][4] ──►                     notification-group   C1  C2  C3
  key = orderId picks the partition             (one consumer per partition inside a group)
```

**Say:**
- A topic is an **append-only log** split into **partitions**
- The **key** (our `orderId`) picks the partition: `hash(key) % partitions`
- Messages stay on disk (7 days by default), even after being read
- Each **consumer group** has its own **bookmark (offset)**, so groups are independent
- In a group, **one consumer per partition**, so partitions cap parallelism

**Brokers, leaders, replicas** (production-style cluster):

```
┌─ Broker 1 ──────────────────┐  ┌─ Broker 2 ──────────────────┐  ┌─ Broker 3 ──────────────────┐
│ P0  [E1][E4]         LEADER │  │ P0  [E1][E4]       follower │  │ P0  [E1][E4]       follower │
│ P1  [E2]           follower │  │ P1  [E2]             LEADER │  │ P1  [E2]           follower │
│ P2  [E3]           follower │  │ P2  [E3]           follower │  │ P2  [E3]             LEADER │
└─────────────────────────────┘  └─────────────────────────────┘  └─────────────────────────────┘

Producer writes to each partition's LEADER; followers copy it; consumers read from the leader.
If a broker dies, an in-sync follower becomes the new leader.
```

| Term | Meaning |
|---|---|
| **Broker** | One Kafka server. Stores partitions on disk, serves producers and consumers |
| **Leader** | The one copy of a partition that handles all reads and writes |
| **Follower (replica)** | Other copies that continuously copy the leader |
| **Replication factor** | How many copies of each partition exist |
| **ISR** | In-sync replicas: the copies fully caught up with the leader |

**Our setup** (one broker on a laptop):

```
┌─ Broker 1  localhost:9092   (our only broker) ───────────────┐
│ order-events-0   LEADER   (no follower)                      │
│ order-events-1   LEADER   (no follower)                      │
│ order-events-2   LEADER   (no follower)                      │
│ __consumer_offsets-0 ... -49   the groups' bookmarks         │
└──────────────────────────────────────────────────────────────┘

Our describe output:  Partition 0..2   Leader: 1   Replicas: 1   Isr: 1
Replicas and Isr list BROKER IDS, so '1' = broker 1.  Replication factor = 1: no redundancy.
```

| | Production-style | Our project |
|---|---|---|
| Brokers | 3 or more | 1 |
| Replication factor | 3 | 1 |
| If the broker fails | A follower takes over | Everything stops until it restarts |

Same concepts, same code. Only the cluster size differs.

**What a partition is on disk**

```
<log.dirs>/
   order-events-0/
       00000000000000000000.log          the messages, appended one after another
       00000000000000000000.index        offset  -> position in the .log file
       00000000000000000000.timeindex    time    -> offset
   order-events-1/   ...
   order-events-2/   ...
   __consumer_offsets-0/   ...           group bookmarks, also a topic
```

---

## 5. Pub/Sub: how it works

```
                          ┌──► payment-sub        ──► payment-service
Topic: order-events ──────┼──► inventory-sub      ──► inventory-service
                          └──► notification-sub   ──► notification-service

subscription = own inbox with its own copy; message removed once acked
```

**Say:**
- Fully managed by Google: no servers, partitions or offsets for us
- Each subscription is a durable inbox with its own copy of every message
- The subscriber **acks** each message; no ack means redelivery
- A subscription created later does not get older messages
- Several instances on one subscription share its messages

---

## 6. The toggle: design

```
                    ┌────────────────────────────────┐
                    │        OrderController         │
                    │          placeOrder()          │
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
│      KafkaTemplate.send()      │      │    PubSubTemplate.publish()    │
└────────────────────────────────┘      └────────────────────────────────┘
                 │                                       │
                 ▼                                       ▼
┌────────────────────────────────┐      ┌────────────────────────────────┐
│          Kafka broker          │      │         Google Pub/Sub         │
│       topic order-events       │      │       topic order-events       │
└────────────────────────────────┘      └────────────────────────────────┘
```

**Say:**
- The controller only knows the **interface** `OrderEventPublisher`
- Two implementations, but `@Profile` creates **only the active one**
- The same on the receiving side; both call the same business service

**One line is the switch** (`application.properties`):
```properties
spring.profiles.active=${MESSAGING_PROVIDER:pubsub}     # kafka | pubsub
```

| Same for both brokers | Different per broker |
|---|---|
| `OrderController`, `OrderPlacedEvent` | `OrderProducer` / `OrderPublisher` |
| `PaymentService`, `InventoryService`, `NotificationService` | `PaymentConsumer` / `PaymentSubscriber` (same for inventory, notification) |
| REST endpoint, ports | `application-kafka.properties` / `application-pubsub.properties` |

**Receiving side (payment-service):**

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

**Open in IntelliJ while explaining:** `OrderController` ➜ `OrderEventPublisher` ➜ `OrderProducer` and `OrderPublisher` ➜ `application.properties`.

---

## 7. Annotations used in the code

An **annotation** is a label starting with `@` that you put on a class, method or parameter. It does nothing by itself: it tells **Spring** (the framework) how to treat that piece of code. Spring reads the labels at startup and does the wiring for you.

**General Spring annotations (nothing to do with Kafka or Pub/Sub)**

| Annotation | Put on | Definition | Where we use it |
|---|---|---|---|
| `@SpringBootApplication` | the main class | Starts the app: turns on auto-configuration and scans this package for the classes below | `OrderserviceApplication`, `PaymentserviceApplication`, ... |
| `@RestController` | a class | Marks a class that answers HTTP requests; return values are written as the response body | `OrderController` |
| `@PostMapping("/orders")` | a method | Runs this method when a `POST /orders` request arrives | `OrderController.placeOrder` |
| `@RequestBody` | a parameter | Converts the JSON in the HTTP request body into a Java object (`OrderRequest`) | `placeOrder(@RequestBody OrderRequest ...)` |
| `@Component` | a class | "Spring, create one object of this class and manage it." It becomes a **bean** that can be handed to other classes | `OrderProducer`, `PaymentConsumer`, `PaymentSubscriber`, ... |
| `@Service` | a class | Same as `@Component`, used to mark business logic | `PaymentService`, `InventoryService`, `NotificationService` |
| `@Configuration` | a class | A class that defines beans through `@Bean` methods | `KafkaTopicConfig` |
| `@Bean` | a method | The object this method returns is registered as a bean | `KafkaTopicConfig.orderEventsTopic()` |
| `@Profile("kafka")` | a class | Create this class **only** when that profile is active. This is the toggle | every `*Producer`, `*Consumer`, `*Publisher`, `*Subscriber` |
| `@Value("${gcp.pubsub.topic}")` | a parameter | Fills the value in from a property in `application*.properties` | topic, subscription and partition settings |
| `@EventListener(ApplicationReadyEvent.class)` | a method | Run this method when Spring fires that event: here, once the app has fully started | `PaymentSubscriber.startListening()` |
| `@Override` | a method | Java (not Spring): this method implements the one declared in the interface | `OrderProducer.publish()` |

**Annotation specific to Kafka**

| Annotation | Definition | Where |
|---|---|---|
| `@KafkaListener(topics = "...", groupId = "...")` | Spring runs a background thread that polls the topic and calls this method for each message. `groupId` is the consumer group | `PaymentConsumer.consume()` |

Pub/Sub has no listener annotation here: the subscriber calls `pubSubTemplate.subscribe(...)` itself, and that is why it needs `@EventListener` to start.

**How the three that matter fit together (the toggle):**

```
@Component  +  @Profile("kafka")    ──►  Spring creates this class only when profile = kafka
@Component  +  @Profile("pubsub")   ──►  Spring creates this class only when profile = pubsub
@Value("${...}")                    ──►  reads the topic / group / subscription name from the properties file
```

---

## 8. Properties, serialization, key and value

Each service has three property files. Spring always loads the first one, and loads the second **or** third depending on the active profile.

| File | Loaded when | Holds |
|---|---|---|
| `application.properties` | always | name, port, and the toggle |
| `application-kafka.properties` | profile = `kafka` | Kafka settings |
| `application-pubsub.properties` | profile = `pubsub` | Google project, topic or subscription |

### 8.1 What are key and value?

Every Kafka message is a **key-value pair**:

```
key    = orderId          "d3f1-..."          decides the partition (same key, same partition)
value  = the order as JSON  {"orderId":"d3f1-...","item":"shoes",...}     the actual data
```

In the code: `kafkaTemplate.send(topic, event.orderId(), json)` which is `send(topic, key, value)`.

Pub/Sub messages have **no key**: only the data (our JSON) and optional attributes.

### 8.2 What is serialization?

A network and a disk only carry **bytes**, but our code works with Java objects and text. So something must convert in both directions:

```
 order-service (producer)                          payment-service (consumer)

 OrderPlacedEvent  (Java object)                   OrderPlacedEvent  (Java object)
        │ JsonMapper.writeValueAsString                    ▲ JsonMapper.readValue
        ▼                                                  │
   JSON text  (String)                                JSON text  (String)
        │ Serializer                                       ▲ Deserializer
        ▼                                                  │
      bytes  ─────────────  Kafka broker  ───────────►   bytes
```

| Step | Who does it | Converts |
|---|---|---|
| 1. `JsonMapper.writeValueAsString` | our code | object ➜ JSON text |
| 2. **Serializer** | Kafka client (configured in properties) | text ➜ bytes |
| 3. **Deserializer** | Kafka client (configured in properties) | bytes ➜ text |
| 4. `JsonMapper.readValue` | our code | JSON text ➜ object |

The **serializer** does the sending half, the **deserializer** does the receiving half. They must be a matching pair.

### 8.3 The Kafka properties explained

**Producer side (order-service, `application-kafka.properties`)**

| Property | What it does |
|---|---|
| `spring.kafka.bootstrap-servers=localhost:9092` | Where the Kafka broker is. The client connects here first |
| `spring.kafka.producer.key-serializer=...StringSerializer` | Turns the **key** (a String, our `orderId`) into bytes |
| `spring.kafka.producer.value-serializer=...StringSerializer` | Turns the **value** (a String, our JSON) into bytes |
| `kafka.topic=order-events` | Our own property: the topic name, read with `@Value` |
| `kafka.topic.partitions=3` | Our own property: how many partitions `KafkaTopicConfig` creates |

**Consumer side (payment-service, `application-kafka.properties`)**

| Property | What it does |
|---|---|
| `spring.kafka.bootstrap-servers=localhost:9092` | Broker address |
| `spring.kafka.consumer.key-deserializer=...StringDeserializer` | Turns the key bytes back into a String |
| `spring.kafka.consumer.value-deserializer=...StringDeserializer` | Turns the value bytes back into a String (our JSON) |
| `spring.kafka.consumer.auto-offset-reset=earliest` | For a **new** group with no bookmark: start from the oldest message (the other option, `latest`, skips history) |
| `kafka.consumer.group=payment-group` | Our own property: the group name used by `@KafkaListener`. One group per service = each service gets every message |
| `kafka.topic=order-events` | The topic to read |
| `spring.kafka.listener.concurrency=3` | 3 consumer threads in this service, all in the same group (one per partition) |

**Why String for both?** We convert to JSON ourselves with `JsonMapper`, so Kafka only has to carry text. A `StringSerializer` is the simplest choice and the messages stay readable in the console.

### 8.4 The Pub/Sub properties explained

| Property | What it does |
|---|---|
| `spring.cloud.gcp.project-id=...` | Which Google Cloud project holds the topic. Our own project |
| `gcp.pubsub.topic=order-events` | Our own property: the topic the order service publishes to |
| `gcp.pubsub.subscription=payment-sub` | Our own property: the subscription this service reads |

No serializer is configured: `PubSubTemplate.publish(topic, json)` turns the string into bytes itself, and the subscriber reads it back with `getData().toStringUtf8()`.

### 8.5 The "keep the other broker quiet" lines

```properties
spring.cloud.gcp.pubsub.enabled=false       # in application-kafka.properties
spring.cloud.gcp.core.enabled=false
```

Both libraries are on the classpath all the time. When we run on Kafka, these lines switch the Google libraries off so they do not look for Google credentials.

### 8.6 `application.properties`: name, port, toggle

| Property | What it does |
|---|---|
| `spring.application.name` | The service's name |
| `server.port` | The HTTP port (8081 to 8084) |
| `spring.profiles.active=${MESSAGING_PROVIDER:pubsub}` | **The toggle.** Use env var `MESSAGING_PROVIDER` if set, otherwise `pubsub`. `${NAME:default}` means "this variable, or this default" |

---

## 9. How one order flows (sequence diagrams)

**9.1 Startup: how the profile picks the broker**

```mermaid
sequenceDiagram
    autonumber
    participant Dev as You
    participant S as Spring Boot
    participant K as Kafka beans
    participant G as Pub/Sub beans

    Dev->>S: start service (profile kafka or pubsub)
    S->>S: read application.properties
    S->>S: load application-profile.properties
    alt profile = kafka
        S->>K: create OrderProducer / PaymentConsumer
        S--xG: skip Pub/Sub classes
    else profile = pubsub
        S->>G: create OrderPublisher / PaymentSubscriber
        S--xK: skip Kafka classes
    end
    S->>S: start web server
```

**9.2 One order on Pub/Sub**

```mermaid
sequenceDiagram
    autonumber
    participant C as Postman
    participant O as order-service
    participant T as Pub/Sub topic
    participant P as payment-service
    participant I as inventory-service
    participant N as notification-service

    C->>O: POST /orders
    O->>O: build OrderPlacedEvent (new orderId)
    O->>T: publish(JSON)
    O-->>C: 200 Order placed (does not wait)
    T-->>T: one copy into each subscription
    par each subscription delivers on its own
        T-->>P: payment-sub
        P->>P: processPayment, then ack
    and
        T-->>I: inventory-sub
        I->>I: updateStock, then ack
    and
        T-->>N: notification-sub
        N->>N: sendConfirmation, then ack
    end
```

**9.3 One order on Kafka**

```mermaid
sequenceDiagram
    autonumber
    participant C as Postman
    participant O as order-service
    participant K as Kafka topic
    participant P as payment-group
    participant I as inventory-group
    participant N as notification-group

    C->>O: POST /orders
    O->>O: build OrderPlacedEvent (new orderId)
    O->>K: send(topic, key = orderId, JSON)
    K-->>K: append to partition hash(key) % 3
    O-->>C: 200 Order placed (does not wait)
    par each group polls on its own
        P->>K: poll (after my bookmark)
        K-->>P: message
        P->>P: processPayment, commit offset
    and
        I->>K: poll
        K-->>I: message
        I->>I: updateStock, commit offset
    and
        N->>K: poll
        K-->>N: message
        N->>N: sendConfirmation, commit offset
    end
```

**Say:** same request, same business actions; the only difference is **how the message travels**. Kafka consumers *poll*; Pub/Sub *streams* to the subscriber.

---

## 10. Live demo

**Before you start:** `gcloud auth application-default login` done, Kafka broker ready, 4 services synced, one run configuration per profile per service, logs in a 2x2 grid.

**A. Pub/Sub**

| Step | Do | See |
|---|---|---|
| 1 | Start payment, inventory, notification (profile `pubsub`) | `Listening on subscription '...-sub'` |
| 2 | Start order-service | `profile is active: "pubsub"`, `Started OrderserviceApplication` |
| 3 | Postman: `POST http://localhost:8081/orders` | `200  Order placed: <id>` |
| 4 | Look at all four logs | order: `Published to topic`. Receivers: `Received from '...-sub'` + their action |

```json
{"customerId":"c1","item":"shoes","quantity":2,"amount":50}
```

**B. Switch to Kafka**

| Step | Do | See |
|---|---|---|
| 1 | Stop all four services | |
| 2 | Start the broker: `bin\windows\kafka-server-start.bat config\server.properties` | Broker started |
| 3 | Start the four services (profile `kafka`) | `profile is active: "kafka"`, `partitions assigned` |
| 4 | Send the **same** order | `200  Order placed: <id>` |
| 5 | Look at all four logs | order: `Produced to topic`. Receivers: `Consumed: {...}` + their action |

**Say:** *"I did not change any business code. Only the profile."*

| What the log says | Meaning |
|---|---|
| `Published to topic` / `Received from '...-sub'` | Pub/Sub |
| `Produced to topic` / `Consumed:` | Kafka |
| Receiver actions | `Charging customer...`, `Reducing stock...`, `Sending confirmation...` |

**C. A service that is down (works on both)**

1. Stop notification-service
2. Send two orders. Payment and inventory process both as normal
3. Start notification-service: it processes the two it missed

The broker holds the messages for the service that was away.

---

## 11. Kafka deep dive

**11.1 Key and partitions**

```
                                  ┌─► P0  [A1 placed][A1 paid][A1 shipped]
key = orderId ─► hash(key) % 3 ───┼─► P1  [B7 placed][B7 paid]
                                  └─► P2  [C3 placed]

same key  =>  same partition  =>  events of one order stay in order
```

- Same key ➜ same partition ➜ order preserved for that key
- Our key is a random `orderId`, so orders spread across the 3 partitions (the split is by hash, so it will not be perfectly even)
- No key: messages spread across partitions, no per-entity ordering

**11.2 Offsets: the bookmark**

```
Partition 0:   [0] [1] [2] [3] [4] [5] [6]      LOG-END-OFFSET = 7 (next message gets 7)
                          ▲               ▲
          notification-group bookmark     payment-group bookmark
          CURRENT-OFFSET = 3, LAG = 4     CURRENT-OFFSET = 7, LAG = 0
```

- **Offset** = a message's position in a partition
- **Committed offset** = a group's saved "next one to read", stored in Kafka's internal topic `__consumer_offsets`
- `LAG` = how many messages a group still has to read
- `auto-offset-reset=earliest` only matters for a **new** group with no bookmark

**11.3 A service that is down catches up**

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant K as Kafka
    participant P as payment-service
    participant N as notification-service

    Note over N: notification-service is STOPPED
    O->>K: order 1
    O->>K: order 2
    K-->>P: both messages, bookmark moves
    Note over K: notification-group bookmark stays put, LAG = 2
    Note over N: notification-service STARTED
    N->>K: where is my bookmark?
    K-->>N: offset saved at the old position
    K-->>N: order 1, order 2
    N->>N: sendConfirmation x2, bookmark moves, LAG = 0
```

**11.4 Commands to inspect live** (in `D:\Projects\kafka_2.13-4.3.2`)

```powershell
bin\windows\kafka-topics.bat          --bootstrap-server localhost:9092 --describe --topic order-events
bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --list
bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group payment-group
```

| Column | Meaning |
|---|---|
| `CURRENT-OFFSET` | The group's bookmark |
| `LOG-END-OFFSET` | Where the next new message will go |
| `LAG` | Still to read (0 = caught up) |
| `CONSUMER-ID` | Which consumer thread owns this partition |

**11.5 Consumers vs partitions:** inside a group the rule is **partitions ≥ consumers**. We run 3 partitions and 3 consumer threads per service (`spring.kafka.listener.concurrency=3`). A fourth consumer would sit idle.

---

## 12. When things fail: stuck and bad messages

We tested a **bad message** (`this is not json`) on both brokers. The consumer receives it, but processing throws an error.

```
PUB/SUB                                         KAFKA

bad message ──► subscriber fails                bad message ──► consumer fails
                nack()                                          retry x10 (no wait)
                redelivered again and again                     "BackOff ... exhausted"
                forever, until acked                            skipped, bookmark moves on
```

| | Pub/Sub | Kafka |
|---|---|---|
| Retries | Endless, until acked or dead-lettered | 10 quick attempts (1 try + 9 retries) |
| Log you see | `Processing failed, will be redelivered`, repeating | `FixedBackOff{interval=0, currentAttempts=10, maxAttempts=9} exhausted` |
| Blocks good messages? | No, they are independent | Briefly, only in the same partition (head-of-line blocking) |
| After the failure | Stays in the subscription until you ack it | Stays in the topic but is skipped: `LAG` shows 0 |
| Failure is | Loud | Quiet: easy to miss |
| The fix | Dead-letter topic after N attempts | Dead-letter topic via `DeadLetterPublishingRecoverer` |

**Say:**
- Pub/Sub never gives up on a bad message. Kafka gives up after 10 tries and moves on
- Either way, a real system needs a **dead-letter topic** so bad messages are parked, not looped or lost
- A bad message holds up the messages behind it **in the same Kafka partition** while it is being retried. With a long retry delay that would be a real outage for that partition

---

## 13. Kafka vs Pub/Sub

| | Apache Kafka | Google Pub/Sub |
|---|---|---|
| Operation | We run it (or buy managed Kafka) | Fully managed, no servers |
| Scaling | Plan partitions and brokers | Automatic |
| Throughput | Very high, tunable | High, elastic |
| History / replay | Kept for a retention period, easy replay | Limited, needs seek and snapshots |
| Ordering | Per partition (same key) | Off by default; ordering keys available |
| Progress tracking | Offset per partition | Ack per message |
| Delivery | At-least-once | At-least-once |
| Failure handling | Retry in the consumer, dead-letter topic by design | Built-in retry and dead-letter topics |
| Ecosystem | Streams, Connect, Schema Registry | BigQuery, Dataflow, Cloud Run, IAM |
| Portability | Runs anywhere | Google Cloud only |
| Cost model | Infrastructure and operations | Pay per use |

| | Pros | Cons |
|---|---|---|
| **Kafka** | Very high throughput, replay, ordering per key, no cloud lock-in | Cluster to operate, learning curve, partitions need planning, consumers per group capped by partitions |
| **Pub/Sub** | Zero ops, auto-scaling, simple, native GCP integration, built-in dead-letter | GCP lock-in, no partition or offset control, limited replay, cost grows with volume |

**When to use which**

| Choose **Kafka** when | Choose **Pub/Sub** when |
|---|---|
| You need to replay history or rebuild state | You are on Google Cloud and want no operations |
| Very high-volume streams (logs, clicks, IoT) | Traffic is spiky or unpredictable |
| Strict ordering per entity matters | Simple fan-out or queueing is enough |
| Stream processing (joins, windows) | You want built-in links to BigQuery or Dataflow |
| On-prem, hybrid or multi-cloud | The team is small and wants the least effort |

**Rule of thumb:** *let the cloud run it* ➜ Pub/Sub. *We need replay, strict ordering, huge volume or independence from one cloud* ➜ Kafka.

---

## 14. Limits and next steps

**Limits of this project**
- Same broker for all four services in a run; switching needs a restart
- The two brokers do not share data
- Services only log: no database, security or real payment
- Delivery is at-least-once, handlers are not yet idempotent
- No compensation if a step fails (for example, restore stock after a failed payment)
- One Kafka broker: no replication
- No dead-letter handling yet

**Next steps:** dead-letter topics on both brokers, idempotent handlers, versioned events or schema registry, failure flows (saga), real storage and monitoring.

---

## 15. Summary

```
One codebase  ──►  one setting  ──►  Kafka  OR  Pub/Sub

Unchanged:  controller, event, business services
Changed:    only the producer/publisher and consumer/subscriber adapters
```

- Events **decouple** services
- **Annotations** (`@Profile`, `@Component`, `@Value`) are how Spring builds only the right classes and fills in the settings
- **Kafka**: a replayable log, strongest for volume, ordering and history
- **Pub/Sub**: managed and elastic, strongest for simplicity on Google Cloud
- Good design lets you **choose the broker late and change it later**

---

## Appendix: quick reference

| Service | Port | Start order |
|---|---|---|
| payment-service | 8082 | 1 |
| inventory-service | 8083 | 2 |
| notification-service | 8084 | 3 |
| order-service | 8081 | 4 (last) |

- **Switch broker:** set **Active profiles** to `kafka` or `pubsub` in each run configuration (or set `MESSAGING_PROVIDER`) and restart all four
- **Pub/Sub setup:** topic `order-events`, pull subscriptions `payment-sub`, `inventory-sub`, `notification-sub`; `gcloud auth application-default login`
- **Kafka setup:** start the broker on `localhost:9092`: `bin\windows\kafka-server-start.bat config\server.properties`. The order service creates `order-events` with 3 partitions

**Test order**
```
POST http://localhost:8081/orders
{"customerId":"c1","item":"shoes","quantity":2,"amount":50}
```

| Problem | Fix |
|---|---|
| Credentials error on Pub/Sub | Re-run `gcloud auth application-default login`, restart the service |
| `Connection to node -1 ... 9092` | The Kafka broker is not running |
| Port already in use | An old instance is running; stop it |
| A receiver gets nothing | All four services must use the **same** profile |
| Pub/Sub keeps logging `Processing failed` | A bad message is stuck: pull it in the Cloud Console with acknowledge enabled |
