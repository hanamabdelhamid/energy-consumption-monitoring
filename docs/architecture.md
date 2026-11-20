# Development architecture

```text
Python producer
    |
    v
Kafka: energy_raw
    |
    v
NiFi: validate / clean / transform
    |
    v
Kafka: energy_cleaned
    |
    v
Spark Structured Streaming
    |
    +----> energy_readings
    +----> energy_analytics
    +----> energy_alerts
             (PostgreSQL)
```

`energy_analytics` and `energy_alerts` are additional topics reserved for future use; the initial producer writes only to `energy_raw`. Spark consumes `energy_cleaned`. NiFi must be configured to publish there before the Spark smoke test receives records.

The current Compose setup is a single-node educational environment: one Kafka broker/controller and one Spark process in local mode. The lecturer's required technologies are included, but the cluster is not fault tolerant or production-ready.
