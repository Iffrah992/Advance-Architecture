# Architecture Overview — Flash Sale Purchase System

> Updated architecture overview incorporating the professor's feedback.  
> Core design remains: **Microservices + Event-Driven + Space-Based Architecture + Admission/FIFO Gate**.

## 0. Project Introduction

### Original Idea

The project started from a simple flash-sale scenario:

- around **10,000 buyers**;
- only **100 limited-stock items**;
- most users try to buy at almost the same time.

The first version uses a simple synchronous architecture with one application and PostgreSQL.

```mermaid
flowchart LR
    U[Buyer] --> A[Spring Boot Application]
    A --> DB[(PostgreSQL)]
    A --> P[Payment Service]
```

This works under normal traffic, but under flash-sale load several architectural bottlenecks appear.

### Bottlenecks We Identified

| ID | Bottleneck | What happens |
|---|---|---|
| **B1** | Shared inventory contention | Thousands of requests compete for the same stock record |
| **B2** | Overselling | Two users may both see the same last item before stock is updated |
| **B3** | Database connection exhaustion | Slow requests keep DB connections busy until the pool runs out |
| **B4** | Slow payment dependency | Waiting for the external payment service delays the purchase flow |
| **B5** | Retry amplification | Slow responses cause users or clients to retry, creating even more load |
| **B6** | Fairness | Without a defined rule, allocation may depend on network timing or which server processes first |

The main lesson from the baseline is that simply adding more application servers does not solve the problem, because the requests still meet at shared resources such as inventory and the database.

### Architecture Direction

No single architecture pattern solves all of these problems, so the final solution combines several patterns:

- **Admission / FIFO Gate** for traffic control and fairness;
- **Space-Based Architecture** for fast high-contention stock handling;
- **Event-Driven Architecture** for asynchronous payment and order flow;
- **Microservices** for separating Inventory, Order and Payment responsibilities;
- **PostgreSQL** as the persistent system of record;
- **Redis** for hot inventory state;
- **Kafka** for durable event communication and replay;
- **Structured logging** for tracing requests across services.

The final architecture therefore evolves from:

```mermaid
flowchart LR
    A[Synchronous Monolith]
    A --> B[Shared PostgreSQL]
    B --> C[Contention / Blocking / Retry Problems]
```

to:

```mermaid
flowchart LR
    U[Buyers] --> G[Admission / FIFO Gate]
    G --> I[Inventory Service]
    I --> R[(Redis / Space-Based Stock)]
    I --> K[(Kafka)]
    K --> O[Order Service]
    K --> P[Payment Service]
    O --> DB[(PostgreSQL)]
    P --> DB
```

The rest of this document explains how the final architecture handles persistence, payment timeouts, Redis failure recovery, consistency, and observability.

## 1. Final Architecture

The final design keeps the same hybrid architecture, but makes persistence, failure recovery, payment timeout handling, and observability explicit.

```mermaid
flowchart LR
    U[Buyers] --> G[Admission / FIFO Gate]
    G --> I[Inventory Service]

    I --> R[(Redis / Space-Based Stock)]
    I --> K[(Kafka)]

    K --> O[Order Service]
    K --> P[Payment Service]

    O --> DB[(PostgreSQL)]
    P --> DB

    P --> K
    K --> I

    I --> DB

    L[Structured Logging / Correlation ID]
    G -.logs.-> L
    I -.logs.-> L
    O -.logs.-> L
    P -.logs.-> L
```

### Component roles

| Component | Role |
|---|---|
| Admission / FIFO Gate | Controls burst traffic and defines processing order |
| Inventory Service | Owns stock reservation and release |
| Redis | Handles hot in-memory stock state and atomic stock claims |
| Kafka | Carries durable events and allows replay after failures |
| Order Service | Creates and updates order state |
| Payment Service | Processes payment asynchronously |
| PostgreSQL | Stores permanent orders, reservations, payment and final inventory state |
| Logging | Traces one request across all services |

---

## 2. Why Redis, Kafka and PostgreSQL are all needed

They solve different problems.

| Technology | Main responsibility |
|---|---|
| **Redis** | Speed — current hot inventory state |
| **Kafka** | Event flow — reliable communication and replay |
| **PostgreSQL** | Persistence — durable business state |
| **Logging** | Observability — debugging and tracing |

Redis is not the permanent source of truth. PostgreSQL remains the persistent system of record.

Kafka does not replace Redis because Kafka records events, while Redis provides fast mutable inventory state.

---

## 3. Reservation and Persistence Flow

The previous architecture needed a clearer persistence path between the space-based stock and PostgreSQL.

```mermaid
sequenceDiagram
    actor B as Buyer
    participant G as Admission / FIFO Gate
    participant I as Inventory Service
    participant R as Redis
    participant K as Kafka
    participant O as Order Service
    participant DB as PostgreSQL

    B->>G: Purchase request
    G->>I: Admit request in FIFO order
    I->>R: Atomic stock claim

    alt Stock available
        R-->>I: Reservation successful
        I->>K: Publish StockReserved
        K->>O: Consume StockReserved
        O->>DB: Store reservation + pending order
        O-->>B: Purchase status = Pending
    else Sold out
        R-->>I: No stock available
        I-->>B: Sold out
    end
```

A reservation is therefore not left only in Redis.

The durable path is:

```mermaid
flowchart LR
    R[(Redis Stock Claim)]
    R --> I[Inventory Service]
    I -->|StockReserved| K[(Kafka)]
    K --> O[Order / Persistence Consumer]
    O --> DB[(PostgreSQL)]
```

---

## 4. Payment Flow and Reservation Timeout

Payment is processed outside the stock reservation transaction.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant P as Payment Service
    participant O as Order Service
    participant I as Inventory Service
    participant R as Redis
    participant DB as PostgreSQL

    K->>P: PaymentRequested
    P->>P: Attempt payment

    alt Payment succeeds
        P->>K: PaymentSucceeded
        K->>O: PaymentSucceeded
        O->>DB: Order = CONFIRMED
    else Payment fails
        P->>P: Retry within configured limit
        alt Retry succeeds
            P->>K: PaymentSucceeded
            K->>O: PaymentSucceeded
            O->>DB: Order = CONFIRMED
        else Retry limit or timeout reached
            P->>K: PaymentFailed
            K->>O: PaymentFailed
            O->>DB: Order = FAILED
            K->>I: ReleaseStock
            I->>R: Return one unit
            I->>DB: Reservation = RELEASED
        end
    end
```

The exact retry count and timeout can remain configurable.

The important rule is:

> A reservation must eventually become either **CONFIRMED** or **RELEASED / FAILED**.

A reservation TTL prevents stock from staying in a pending state forever.

---

## 5. Redis Failure Recovery

Redis is used for speed, but the system must be able to recover if it becomes unavailable.

```mermaid
flowchart TD
    F[Redis Failure Detected]
    F --> S[Pause new stock claims]
    S --> RP[Recover Redis from replica / AOF]
    RP --> DB[Read durable reservations and orders from PostgreSQL]
    DB --> K[Replay unprocessed stock events from Kafka]
    K --> B[Rebuild Redis stock state]
    B --> C[Run consistency reconciliation]
    C --> Q{State consistent?}
    Q -->|Yes| R[Resume sale]
    Q -->|No| H[Keep sale paused and raise alert]
```

The system should not immediately switch live stock claims to PostgreSQL while Redis is unavailable, because this could create two separate inventory authorities.

---

## 6. Redis Persistence and Recovery Layers

```mermaid
flowchart TD
    A[Redis Primary]
    A --> B[Redis Replica]
    A --> C[AOF Persistence]
    A --> D[Kafka Event History]
    D --> E[PostgreSQL Durable State]

    B --> F[Fast failover]
    C --> F
    D --> G[Replay missing operations]
    E --> G
```

The recovery mechanisms have different purposes:

- **Redis replica** — fast failover
- **AOF** — Redis state recovery
- **Kafka** — durable history of events
- **PostgreSQL** — permanent business records

---

## 7. Redis and PostgreSQL Consistency

The system needs a reconciliation rule so that Redis and PostgreSQL cannot silently drift apart.

```mermaid
flowchart LR
    I[Initial Stock]
    A[Available Stock]
    R[Active Reservations]
    C[Confirmed Sales]

    A --> X[Consistency Check]
    R --> X
    C --> X
    I --> X

    X --> Y{Initial = Available + Reserved + Confirmed?}
    Y -->|Yes| OK[Consistent]
    Y -->|No| ERR[Log mismatch and reconcile]
```

The main invariant is:

> **Initial Stock = Available Stock + Active Reservations + Confirmed Sales**

Example:

> **100 = 73 available + 7 reserved + 20 confirmed**

---

## 8. Logging and Traceability

Logging is used for observability, not as the main recovery mechanism.

Each purchase receives one correlation ID that travels through the whole architecture.

```mermaid
flowchart LR
    G[Gateway<br/>PURCHASE-4839]
    I[Inventory<br/>PURCHASE-4839]
    K[Kafka Event<br/>PURCHASE-4839]
    O[Order<br/>PURCHASE-4839]
    P[Payment<br/>PURCHASE-4839]
    DB[PostgreSQL<br/>PURCHASE-4839]

    G --> I --> K --> O --> P --> DB
```

This allows the team to trace:

- where a request failed;
- how long each step took;
- whether an event was processed;
- whether a payment retry occurred;
- whether stock was released correctly.

Kafka and PostgreSQL support durable recovery. Logs support diagnosis and monitoring.

---

## 9. Final Architecture Decisions

| Decision | Reason |
|---|---|
| **Admission / FIFO Gate** | Controls sudden traffic and provides a defined fairness order |
| **Redis / Space-Based inventory** | Removes the hot inventory state from the PostgreSQL request path |
| **Atomic stock claim** | Prevents overselling |
| **Kafka** | Supports asynchronous event flow and durable replay |
| **Microservices** | Separates Inventory, Order and Payment responsibilities |
| **PostgreSQL** | Stores durable business state |
| **Idempotency** | Prevents duplicate orders and charges |
| **Payment timeout / retry policy** | Prevents stock from remaining reserved forever |
| **Redis recovery and reconciliation** | Allows inventory state to be rebuilt safely |
| **Correlation IDs and structured logging** | Makes distributed requests traceable |

---

## 10. Final Architecture Summary

The selected architecture is:

> **Microservices + Event-Driven Architecture + Space-Based Architecture + Server-Side Admission Control**

with:

- **Redis** for hot inventory state;
- **Kafka** for durable event communication and replay;
- **PostgreSQL** as the persistent system of record;
- **structured logging** for traceability.

The key persistence path is:

```mermaid
flowchart LR
    A[Atomic Reservation in Redis]
    A --> B[StockReserved Event]
    B --> C[(Kafka)]
    C --> D[Order / Persistence Consumer]
    D --> E[(PostgreSQL)]
```

This makes the fast inventory path explicit while still ensuring that successful reservations become durable.
