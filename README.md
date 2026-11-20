# Real-time Energy Consumption Monitoring — Development Environment

This repository provides a reproducible local environment for the team's Big Data project. It uses Docker Compose so Windows, macOS, and Linux team members can run the same service versions.

## Services

| Service | Image/version | Host access | Purpose |
|---|---|---|---|
| Kafka | `apache/kafka:4.4.0` | `localhost:9092` | Raw and processed topics |
| NiFi | `apache/nifi:2.8.0` | `https://localhost:8443/nifi` | Visual ETL flow |
| Spark | `apache/spark:4.3.0-java21-python3` | UI `localhost:4040` while a job runs | Structured Streaming / analytics |
| PostgreSQL | `postgres:18.7` | `localhost:5432` | Store processed results |
| Python producer | Built locally from `producer/Dockerfile` | No host port | Generate simulated readings into Kafka |
| Kafka topic initializer | `apache/kafka:4.4.0` | No host port | Create project topics at startup |

The stack is intended for local development and course demonstration, not production deployment. Kafka and PostgreSQL use local development settings. Do not expose these ports to the public internet.

## 1. Install once on each developer computer

Each team member who wants to run the project needs:

- Docker Desktop (Windows/macOS) or Docker Engine + Docker Compose plugin (Linux)
- Git
- A code editor such as VS Code

Docker Compose and the application services are supplied by Docker; do not separately install Kafka, NiFi, Spark, or PostgreSQL on the host. DBeaver is optional for inspecting the database.

## 2. Clone and configure

```bash
git clone YOUR_REPOSITORY_URL
cd energy-consumption-monitoring
```

Copy `.env.example` to `.env`.

PowerShell:

```powershell
Copy-Item .env.example .env
```

Linux/macOS:

```bash
cp .env.example .env
```

The example values are for local development only. `.env` is ignored by Git. Do not commit it. Keep the NiFi password at least 12 characters long.

## 3. Validate and start

Check Docker:

```bash
docker --version
docker compose version
```

Validate the Compose file:

```bash
docker compose config
```

Build the producer image and start the services:

```bash
docker compose up -d --build
```

The first startup downloads several large images, so it can take a while and needs a stable internet connection.

Check status:

```bash
docker compose ps
```

View service logs:

```bash
docker compose logs -f kafka
docker compose logs -f producer
docker compose logs -f nifi
```

## 4. Check Kafka topics and generated messages

The topic initializer creates:

- `energy_raw`
- `energy_cleaned`
- `energy_analytics`
- `energy_alerts`

List topics:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
```

Read a few raw messages:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic energy_raw --from-beginning --max-messages 5
```

The Python producer publishes one reading per simulated device every five seconds by default. Adjust `GENERATOR_INTERVAL_SECONDS` in `.env`, then recreate the producer:

```bash
docker compose up -d --force-recreate producer
```

## 5. Open NiFi

Open `https://localhost:8443/nifi` and sign in using `NIFI_USERNAME` and `NIFI_PASSWORD` from `.env`. The local image uses HTTPS with a generated/self-signed certificate, so the browser may show a certificate warning during local development.

The ETL flow is not preloaded. Follow `nifi/README.md` to create a flow that consumes `energy_raw`, validates/transforms records, and publishes valid readings to `energy_cleaned`. Export the flow to `nifi/flows/` and commit it so all members can share it.

## 6. Run the Spark Kafka smoke test

The Spark container stays running but idle. After the NiFi flow is publishing to `energy_cleaned`, run:

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master 'local[*]' \
  --conf spark.ui.bindAddress=0.0.0.0 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
  /opt/spark/work-dir/jobs/streaming_smoke_test.py
```

This first job parses incoming records and prints them. It is an integration test, not the final analytics job. Later, add window aggregations, anomaly detection, and PostgreSQL writes. See `spark/README.md`.

## 7. Inspect PostgreSQL

Connection from DBeaver or another host application:

- Host: `localhost`
- Port: `5432`
- Database: value of `POSTGRES_DB` in `.env` (default `energy_db`)
- Username: value of `POSTGRES_USER` (default `energy_user`)
- Password: value of `POSTGRES_PASSWORD`

Check the tables from the terminal:

```bash
docker compose exec postgres psql -U energy_user -d energy_db -c "\\dt"
```

From another Compose container, the database host is `postgres`, not `localhost`.

## 8. Stop and reset

Stop containers but keep persisted Kafka, NiFi, and PostgreSQL data:

```bash
docker compose down
```

Delete containers **and all named volumes/data** (destructive reset):

```bash
docker compose down -v
```

Do not use `down -v` unless you intend to erase the local database, Kafka messages, and NiFi state.

## Networking rule

Inside the Compose network, services use service names and container ports:

- Kafka: `kafka:19092`
- PostgreSQL: `postgres:5432`

From a tool running on the developer's computer, use the published host ports:

- Kafka: `localhost:9092`
- PostgreSQL: `localhost:5432`
- NiFi: `https://localhost:8443/nifi`

Do not use `localhost` for Kafka or PostgreSQL from inside another container: inside a container, `localhost` means that same container.

## Team notes

- Commit `compose.yaml`, Dockerfiles, SQL, schemas, scripts, and exported NiFi flows.
- Never commit `.env`, database data, Kafka data, NiFi repositories, or generated logs.
- Every developer has their own local containers and volumes. The configuration is shared through Git; runtime data is not automatically shared.
- Pin versions consistently. Do not change an image to `latest` without agreeing with the team.
- The current stack uses single-node Kafka and local-mode Spark for a course development environment. It demonstrates the required toolchain but is not a production cluster.
