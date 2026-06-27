# BookARide (Scala)

Event-driven ride-share platform — Scala 2.13, cats-effect, fs2, fs2-kafka, http4s, Doobie.
Full design: [docs/bookaride-scala-tdd.md](docs/bookaride-scala-tdd.md).

## Modules
- `domain` — pure domain model, no IO
- `common-events` — shared event schemas (circe)
- `location-service` — location ingestion, Redis GEO, presence
- `trip-service` — trip lifecycle, outbox, HTTP API
- `matching-service` — Kafka-consumer-only matching engine

## Running tests
```
sbt test
```
