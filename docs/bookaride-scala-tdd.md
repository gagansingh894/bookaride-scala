# BookARide — Technical Design Document
### Event-Driven Ride-Share Platform — Scala 2.13 / Typelevel

**Status:** Draft v1 — implementation reference
**Stack:** Scala 2.13, cats-effect, fs2, fs2-kafka, http4s, Doobie, circe

---

## 1. Purpose & Context

This is a greenfield ride-share platform built as a structured Scala learning vehicle and portfolio piece. The central design principle, decided up front rather than discovered as a fix: **no service calls another service synchronously on a latency-critical path.** Specifically, the Matching Service never makes an HTTP call to look up driver locations — it subscribes to the same location event stream everyone else does and builds its own view. This single decision is what makes the rest of the architecture (event sourcing, CQRS-style local read models, transactional outbox) cohere rather than feeling bolted on.

It keeps three logical responsibilities — location ingestion, trip lifecycle, matching — and uses three patterns that read well in interviews and map directly onto production fintech/trust-adjacent systems:

- **Event sourcing** for the Trip aggregate
- **Transactional outbox** for exactly-the-event-you-committed delivery
- **CQRS-style local read models** (each service owns the data it needs to query, rather than calling another service for it)

## 2. Scope

**In scope:** trip lifecycle (request → match → in progress → completed/cancelled), location ingestion, matching algorithm, Kafka event backbone, Postgres + Redis persistence, HTTP command/query API.

**Out of scope (stubbed or noted as future work):** payments, real push/SMS delivery, surge pricing, multi-region deployment, full auth/authz (a simple bearer token is assumed).

## 3. High-Level Architecture

```mermaid
graph TB
    R2[Rider App] -->|HTTP ping| LS[Location Service]
    D2[Driver App] -->|HTTP ping| LS
    LS -->|writes| REDIS[(Redis GEO)]
    LS -->|publishes LocationUpdated| K1[(Kafka: location.updated)]

    RC[Rider App] -->|POST /trips| TS[Trip Service]
    TS -->|commit + outbox row| PG[(Postgres)]
    TS -.->|relay polls outbox| K2[(Kafka: trip.requested)]

    K1 -->|consumes, builds local geo view| MS[Matching Service]
    K2 -->|consumes| MS
    MS -->|publishes| K3[(Kafka: driver.matched / match.failed)]
    K3 -->|consumes, transitions aggregate| TS
```

No service calls another service synchronously. All cross-service coordination happens through Kafka — including the matching path, where Matching Service maintains its own materialized view of "where are available drivers right now" rather than querying Location Service on demand. This removes the one dependency that would otherwise sit on the latency-critical match path.

## 4. Bounded Contexts

| Service | Owns | Exposes | Consumes |
|---|---|---|---|
| **Location Service** | Live driver/rider positions (Redis GEO) | `POST /locations` | — |
| **Trip Service** | Trip aggregate / event log (Postgres) | `POST /trips`, `POST /trips/{id}/cancel`, `POST /trips/{id}/start`, `POST /trips/{id}/complete`, `GET /trips/{id}` | `driver.matched`, `match.failed` |
| **Matching Service** | Local geospatial read model (in-memory + Redis backup) | — (event-driven only) | `location.updated`, `trip.requested` |

No service calls another service synchronously. All cross-service coordination happens through Kafka.

## 5. Domain Model

```scala
// Opaque-ish ID types (value classes)
final case class TripId(value: java.util.UUID)
final case class RiderId(value: java.util.UUID)
final case class DriverId(value: java.util.UUID)

final case class GeoPoint(lat: Double, lng: Double)

sealed trait TripStatus
object TripStatus {
  case object Requested      extends TripStatus
  case object Matching       extends TripStatus
  case object Matched        extends TripStatus
  case object DriverEnRoute  extends TripStatus
  case object InProgress     extends TripStatus
  case object Completed      extends TripStatus
  case object Cancelled      extends TripStatus
  case object MatchFailed    extends TripStatus
}

final case class Trip(
  id: TripId,
  riderId: RiderId,
  driverId: Option[DriverId],
  pickup: GeoPoint,
  dropoff: GeoPoint,
  status: TripStatus,
  version: Long // for optimistic concurrency on event-sourced writes
)
```

Domain transitions are modeled as pure functions `(Trip, Command) => Either[DomainError, (Trip, TripEvent)]` — no `IO` in this layer at all. This is the part you unit-test exhaustively with ScalaCheck.

## 6. Trip State Machine

```mermaid
stateDiagram-v2
    [*] --> Requested: rider requests trip
    Requested --> Matching: matching service picks up event
    Matching --> Matched: driver claimed
    Matching --> MatchFailed: no driver found in window
    Matched --> DriverEnRoute: driver accepts
    Matched --> Cancelled: rider/driver cancels
    DriverEnRoute --> InProgress: driver starts trip
    DriverEnRoute --> Cancelled: cancelled before pickup
    InProgress --> Completed: trip ends
    MatchFailed --> Requested: retry (optional, future)
    Cancelled --> [*]
    Completed --> [*]
```

## 7. Event Schemas

All events share an envelope for idempotency and ordering:

```scala
final case class EventEnvelope[A](
  eventId: java.util.UUID,     // dedup key for consumers
  aggregateId: String,         // tripId / driverId — used as Kafka partition key
  occurredAt: java.time.Instant,
  version: Long,                // aggregate version this event produced
  payload: A
)
```

| Event | Topic | Key | Payload fields |
|---|---|---|---|
| `LocationUpdated` | `location.updated` | entityId (driver/rider) | entityId, entityType, GeoPoint, ts |
| `TripRequested` | `trip.requested` | tripId | tripId, riderId, pickup, dropoff |
| `DriverMatched` | `driver.matched` | tripId | tripId, driverId, etaSeconds |
| `MatchFailed` | `match.failed` | tripId | tripId, reason |
| `TripStarted` | `trip.lifecycle` | tripId | tripId |
| `TripCompleted` | `trip.lifecycle` | tripId | tripId, fare (stub) |
| `TripCancelled` | `trip.lifecycle` | tripId | tripId, cancelledBy |

`trip.lifecycle` is one topic carrying a sealed `TripEvent` ADT (tagged via circe discriminator) rather than three separate topics — keeps consumer ordering trivial since they're all keyed by `tripId`.

## 8. Sequence Diagrams

### 8.1 Happy path

```mermaid
sequenceDiagram
    participant Rider
    participant TripService
    participant Postgres
    participant Outbox as Outbox Relay
    participant Kafka
    participant Matching
    participant Driver

    Rider->>TripService: POST /trips
    TripService->>Postgres: insert trip row + outbox row (1 txn)
    Postgres-->>TripService: committed
    TripService-->>Rider: 201 Created (tripId)
    Outbox->>Postgres: poll unpublished rows
    Outbox->>Kafka: publish TripRequested
    Outbox->>Postgres: mark published

    Kafka->>Matching: TripRequested
    Matching->>Matching: query local geo view, claim nearest driver
    Matching->>Kafka: publish DriverMatched

    Kafka->>TripService: DriverMatched
    TripService->>Postgres: append event, status -> Matched

    Driver->>TripService: POST /trips/{id}/start
    TripService->>Postgres: append TripStarted, status -> InProgress

    Driver->>TripService: POST /trips/{id}/complete
    TripService->>Postgres: append TripCompleted, status -> Completed
```

### 8.2 Location ingestion (independent of trip flow)

```mermaid
sequenceDiagram
    participant Driver
    participant LocationService
    participant Redis
    participant Kafka
    participant Matching

    loop every N seconds
        Driver->>LocationService: POST /locations {lat, lng}
        LocationService->>Redis: GEOADD drivers:geo
        LocationService->>Kafka: publish LocationUpdated
    end
    Kafka->>Matching: LocationUpdated
    Matching->>Matching: update local Ref[Map[DriverId, DriverState]]
```

### 8.3 No drivers available

```mermaid
sequenceDiagram
    participant Matching
    participant Kafka
    participant TripService

    Matching->>Matching: search window expires, 0 candidates
    Matching->>Kafka: publish MatchFailed(reason=NoDriversNearby)
    Kafka->>TripService: MatchFailed
    TripService->>TripService: status -> MatchFailed
    Note over TripService: future: auto-retry with wider radius
```

### 8.4 Mid-match cancellation (race to handle)

```mermaid
sequenceDiagram
    participant Rider
    participant TripService
    participant Kafka
    participant Matching

    Rider->>TripService: POST /trips/{id}/cancel
    TripService->>TripService: status -> Cancelled, append TripCancelled
    TripService->>Kafka: publish TripCancelled
    Kafka->>Matching: TripCancelled (matching may have already matched)
    Matching->>Matching: if driver was claimed, release back to pool
```

This race (cancel arrives after match already happened) is a deliberate edge case worth implementing — it's a good idempotency/consistency talking point.

## 9. Presence Expiry & Trip Timeout Handling

**Problem:** a rider (or driver) can go offline mid-flow — after `TripRequested` but before/during matching, or after `Matched` but before pickup. Nothing in the request/response flow tells anyone this happened; the only signal is the absence of further heartbeats.

**Detection — push path (primary):**

Redis heartbeat keys (`driver:{id}:heartbeat`, `rider:{id}:heartbeat`, both TTL'd from location pings) are the presence source of truth. Rather than polling for staleness, enable Redis keyspace notifications (`notify-keyspace-events Ex`) so Redis itself emits an event the instant a TTL key dies — no extra writes, no extra polling cadence to tune.

Location Service subscribes to `__keyevent@0__:expired`, filters for heartbeat keys, and publishes a `PresenceExpired` event to Kafka. Trip Service and Matching Service both consume it:

- **Trip Service:** if the expired entity is the rider (or matched driver) on a trip still in `Requested`/`Matching`/`Matched`/`DriverEnRoute`, immediately append `TripCancelled(reason=PresenceExpired)` and publish it.
- **Matching Service:** consuming `TripCancelled` releases any claimed driver back to `Available` — this is the exact same compensation path as §8.4 (mid-match cancellation race), just triggered by presence loss instead of an explicit cancel call. If the expired entity is itself a *driver* who was claimed/matched, Matching Service releases the claim directly and Trip Service cancels the trip on the same event.

```mermaid
sequenceDiagram
    participant Redis
    participant LocationService
    participant Kafka
    participant TripService
    participant Matching

    Note over Redis: rider/driver heartbeat key TTL expires
    Redis->>LocationService: keyspace notification (expired)
    LocationService->>Kafka: publish PresenceExpired{entityId, entityType}
    Kafka->>TripService: PresenceExpired
    TripService->>TripService: find active trip for entity, append TripCancelled(reason=PresenceExpired)
    TripService->>Kafka: publish TripCancelled
    Kafka->>Matching: TripCancelled
    Matching->>Matching: release claimed driver back to Available
```

**Detection — sweep path (backstop):** the push path can miss events (Redis restart without persistence of the notify config, a dropped message, Location Service briefly down). Keep the periodic sweep as a safety net, just on a more generous interval since it's now a fallback rather than the primary mechanism: `SELECT trips WHERE status IN (Matched, DriverEnRoute) AND updated_at < now() - 60s`, cancel anything still stuck. Same compensation path applies.

This gives near-real-time cancellation in the common case (seconds) while still guaranteeing no trip is stuck forever even if a notification is lost.

**Event schema addition:**

| Event | Topic | Key | Payload fields |
|---|---|---|---|
| `PresenceExpired` | `presence.expired` | entityId | entityId, entityType (rider/driver), expiredAt |

## 10. Transactional Outbox Pattern

Problem it solves: writing to Postgres and publishing to Kafka are two separate systems; you cannot do both atomically without this pattern (or CDC like Debezium).

**Outbox table:**

```sql
CREATE TABLE outbox_events (
  id            UUID PRIMARY KEY,
  aggregate_id  TEXT NOT NULL,
  event_type    TEXT NOT NULL,
  payload       JSONB NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at  TIMESTAMPTZ NULL
);
CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;
```

**Write path:** every Trip Service command handler writes the trip row update and the outbox row in the **same Doobie transaction**. If either fails, both roll back — no possibility of a committed state change with no corresponding event.

**Relay:** a separate fs2 `Stream.awakeEvery[IO](500.millis)` polls unpublished rows, publishes to Kafka, then marks `published_at`. For a single instance this is sufficient; note for production you'd use `SELECT ... FOR UPDATE SKIP LOCKED` if running multiple relay instances, or swap to Debezium CDC off the WAL.

```mermaid
graph LR
    A[Command Handler] -->|1 txn| B[(trips table + outbox_events)]
    C[Outbox Relay] -->|poll unpublished| B
    C -->|publish| D[(Kafka)]
    C -->|mark published| B
```

## 11. CQRS-Style Local Read Models

Rather than a full separate read database, this project keeps it pragmatic:

- **Matching Service's geo view** is a genuine read model: sourced entirely from `location.updated`, held as `Ref[IO, Map[DriverId, DriverState]]` in memory, with Redis as a warm-restart backup. This is the one place CQRS is load-bearing — it's what removes the synchronous call.
- **Trip Service queries** (`GET /trips/{id}`) read from the same Postgres table the writes go to. Full CQRS with a separate read store would be over-engineering here; noted as a future enhancement if query load ever diverges from write load.

## 12. Kafka Topic Design

| Topic | Key | Partitions | Retention | Notes |
|---|---|---|---|---|
| `location.updated` | entityId | 6 | 1 hour | High volume, ephemeral — it's a live signal, not history |
| `trip.requested` | tripId | 3 | 7 days | |
| `driver.matched` | tripId | 3 | 7 days | |
| `match.failed` | tripId | 3 | 7 days | |
| `trip.lifecycle` | tripId | 3 | 30 days | Started/Completed/Cancelled, tagged ADT |
| `presence.expired` | entityId | 3 | 1 day | Driven by Redis keyspace notifications on heartbeat TTL expiry |

Partitioning by `tripId`/`entityId` guarantees per-aggregate ordering without needing a global ordering guarantee.

## 13. Persistence Schema

**Postgres (Trip Service):**

```sql
CREATE TABLE trips (
  id          UUID PRIMARY KEY,
  rider_id    UUID NOT NULL,
  driver_id   UUID NULL,
  pickup_lat  DOUBLE PRECISION NOT NULL,
  pickup_lng  DOUBLE PRECISION NOT NULL,
  dropoff_lat DOUBLE PRECISION NOT NULL,
  dropoff_lng DOUBLE PRECISION NOT NULL,
  status      TEXT NOT NULL,
  version     BIGINT NOT NULL DEFAULT 0,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE trip_events (
  id           UUID PRIMARY KEY,
  trip_id      UUID NOT NULL REFERENCES trips(id),
  event_type   TEXT NOT NULL,
  payload      JSONB NOT NULL,
  version      BIGINT NOT NULL,
  occurred_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

`trip_events` is the append-only log (event sourcing); `trips` is a denormalized projection kept in sync in the same transaction, purely so `GET /trips/{id}` doesn't need to fold the event log on every read.

**Redis (Location Service + Matching Service):**
- `drivers:geo` — GEO set, one entry per online driver
- `driver:{id}:heartbeat`, `rider:{id}:heartbeat` — TTL keys (e.g. 30s) used to infer online/offline; `notify-keyspace-events Ex` enabled so their expiry emits a keyspace notification consumed by Location Service (see §9)

## 14. Matching Algorithm

V1: greedy nearest-available-driver.

1. On `TripRequested`, query local `Ref[Map[DriverId, DriverState]]` for drivers within radius R, sorted by distance.
2. Attempt to **claim** the nearest one atomically (`Ref.modify` — set status to `Reserved` only if currently `Available`).
3. If claim succeeds → publish `DriverMatched`. If it fails (lost a race to another trip request) → try next candidate.
4. If no candidates within a configurable search window (e.g. 10s) → publish `MatchFailed`.

This is intentionally simple for v1 and documented as such — a noted future enhancement is **batch-window matching** (collect requests for a short window, solve as a proper bipartite assignment problem to optimize globally rather than greedily), which is the more "real Uber" approach and a good follow-up if you want to push the FP/algorithms angle further.

## 15. Idempotency & Concurrency

- Every consumer tracks processed `eventId`s (or relies on upserts being naturally idempotent, e.g. "set status to X" is safe to apply twice).
- Trip aggregate writes use the `version` column as an optimistic lock — a `DriverMatched` event that arrives against a stale version is rejected/logged rather than corrupting state (handles out-of-order delivery after a cancellation race).
- Matching Service's driver claim is a single atomic `Ref` update — no distributed lock needed as long as Matching Service runs as a single instance; documented as needing a Redis-based claim (e.g. `SETNX`) if scaled horizontally.

## 16. Concurrency & Backpressure (fs2)

- Kafka consumers use `parEvalMap(maxConcurrent)` rather than unbounded `evalMap`, so a slow downstream (e.g. Postgres write) naturally backpressures the consumer rather than buffering unboundedly.
- Location ingestion batches Redis `GEOADD` calls (chunk by time window, e.g. `groupWithin(100, 200.millis)`) instead of one round-trip per ping, since this is the highest-volume stream in the system.

## 17. Resilience

- `cats-retry` for transient Kafka/Postgres/Redis failures with exponential backoff.
- Dead-letter topic (`{topic}.dlq`) for events that fail repeatedly — never silently drop.
- No circuit breakers needed in the traditional sense since nothing is synchronous cross-service; the closest analog is the matching search-window timeout (§14).

## 18. API Contracts (Trip Service)

| Method | Path | Body | Response |
|---|---|---|---|
| POST | `/trips` | `{riderId, pickup, dropoff}` | `201 {tripId, status}` |
| POST | `/trips/{id}/cancel` | `{cancelledBy}` | `200 {status}` |
| POST | `/trips/{id}/start` | — | `200 {status}` |
| POST | `/trips/{id}/complete` | — | `200 {status, fare}` |
| GET | `/trips/{id}` | — | `200 {trip}` |

| Method | Path | Body |
|---|---|---|
| POST | `/locations` | `{entityId, entityType, lat, lng}` |

## 19. Module Layout (sbt multi-project)

```
bookaride/
├── domain/              # pure, zero IO deps — Trip ADT, state machine, matching logic
├── common-events/       # circe codecs for EventEnvelope + all event payloads
├── location-service/    # http4s routes + Redis client + Kafka producer
├── trip-service/        # http4s routes + Doobie + outbox relay + Kafka producer/consumer
├── matching-service/    # Kafka consumer only, local Ref-based read model
└── build.sbt
```

`domain` and `common-events` have no `IO`/effect dependency at all — they're the part covered by property-based tests, and the part that should look unmistakably functional (sealed ADTs, total functions, no nulls/exceptions).

## 20. Testing Strategy

- **Domain logic:** ScalaCheck property tests — e.g. "no sequence of valid commands ever produces an illegal state transition," "version always increments by exactly 1 per event."
- **Service integration:** munit-cats-effect + Testcontainers (Postgres, Kafka, Redis) — spin up real dependencies, test outbox → Kafka → consumer round trips.
- **Contract tests:** round-trip circe encode/decode for every event payload, to catch breaking schema changes early.

## 21. Implementation Roadmap

1. `domain` module: ADTs, state machine, pure command handlers + ScalaCheck tests
2. `common-events`: event envelope + circe codecs + contract tests
3. Trip Service: Postgres schema, Doobie repo, HTTP commands, outbox write (no relay yet)
4. Outbox relay + Kafka producer wiring
5. Location Service: HTTP ingestion, Redis GEOADD, Kafka publish
6. Matching Service: Kafka consumer, local `Ref` read model, claim logic, publish match result
7. Wire Trip Service's Kafka consumer for `DriverMatched`/`MatchFailed`
8. End-to-end happy path test across all three services
9. Cancellation race, match-failure path, idempotency edge cases
10. Dead-letter handling, retry policies, final docs

## 22. Open Questions / Future Enhancements

- Batch-window matching instead of greedy nearest-driver (real bipartite assignment)
- Horizontal scaling of Matching Service (requires distributed driver-claim lock)
- Separate read-store CQRS for Trip queries if read load ever diverges
- Surge pricing, fare calculation, payments integration
- ETA service (currently stubbed as a static field on `DriverMatched`)
- Multi-region partitioning of the Kafka cluster
