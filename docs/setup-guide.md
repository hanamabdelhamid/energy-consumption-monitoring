# Developer setup guide

1. Install Docker Desktop (Windows/macOS) or Docker Engine + Compose plugin (Linux), Git, and an editor.
2. Clone the repository.
3. Copy `.env.example` to `.env` and keep `.env` out of Git.
4. Run `docker compose config` to validate the configuration.
5. Run `docker compose up -d --build`.
6. Run `docker compose ps` and check the logs if any service is unhealthy.
7. Use `docker compose down` to stop the stack. Use `docker compose down -v` only for a full data reset.

All services run in Linux containers. No host-installed Java, Kafka, NiFi, Spark, or PostgreSQL is required. DBeaver is optional.
