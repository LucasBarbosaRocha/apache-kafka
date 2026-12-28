# Apache Kafka with Spring Boot

Producers and consumers built to study **Apache Kafka** with Java 17 and Spring Boot 3. There are two independent examples, one with plain text messages and one with JSON.

This is a study project, based on this [Udemy course](https://www.udemy.com/course/apache-kafka-valdir/).

[Demo video](https://youtu.be/GQ4GIUVGsVU) (in Portuguese)

## Overview

```mermaid
flowchart LR
    C1[POST /producer] --> SP[str-producer]
    SP --> T1([str-topic, 2 partitions])
    T1 --> G1[group-1: 3 listeners]
    T1 --> G2[group-2: listener with interceptor]

    C2[POST /payments] --> PS[payment-service]
    PS --> T2([payment-topic])
    T2 --> F[create-group: anti-fraud]
    T2 --> P[pdf-group: PDF]
    T2 --> E[email-group: email]
```

| Module | Port | Role |
|---|---|---|
| `String/str-producer` | 8081 | Publishes text to `str-topic` |
| `String/str-consumer` | 8082 | Reads `str-topic` |
| `Json/payment-service` | 8080 | Publishes payments as JSON to `payment-topic` |
| `Json/json-consumer` | 8083 | Reads `payment-topic` |

## What each example shows

**JSON: one event, several consumers.** Each listener has its own consumer group, so all three receive every payment. Anti-fraud, PDF and email are simulated with logs and pauses.

**String: sharing work inside a group.** The three listeners in `group-1` split the two partitions of `str-topic`, so each message reaches only one of them, and one listener stays idle. Which one is idle can change between runs, and messages sent close together may all go to the same listener. It also shows:

- a custom annotation, `@StrConsumerCustomListener`, which gathers the default listener settings;
- an error handler, `ErrorCustomHandler`, triggered when a message reaches the `testException` listener, which always throws an exception;
- a `RecordInterceptor`, which runs before the `group-2` listener and logs messages that contain `Teste`.

## Running

Requirements: JDK 17 or 21, and Docker.

Start Kafka and Kafdrop, a web page to browse topics and messages, at http://localhost:19000:

```shell
docker compose up -d
```

Then start each module in its own terminal:

```shell
cd String/str-producer && ./mvnw spring-boot:run
cd String/str-consumer && ./mvnw spring-boot:run
cd Json/payment-service && ./mvnw spring-boot:run
cd Json/json-consumer && ./mvnw spring-boot:run
```

Start the producers first, because they create the topics.

## Trying it out

```shell
curl -i -X POST localhost:8081/producer -H 'Content-Type: text/plain' -d 'Teste 1'

curl -i -X POST localhost:8080/payments \
  -H 'Content-Type: application/json' \
  -d '{"id": 1, "userId": 2, "productId": 3, "cardNumber": "0000"}'
```

Both return `201`. The result shows up in the consumer logs.

## Tests

Run in each module:

```shell
./mvnw test
```

The producer tests start an embedded Kafka, call the endpoint and read the message back from the topic, so they do not need Docker.
