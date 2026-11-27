# Member 5: Spark Streaming Aggregations

This document describes the Member 5 component of the project and gives a step-by-step guide to run it.

- **Job:** `spark/jobs/energy_aggregations.py`
- **Input:** Kafka topic `energy_cleaned` (readings validated by NiFi)
- **Output:** SQL Server table `energy_analytics`
- **Answers:** peak consumption hours and consumption per device type

---

## 1. Role in the pipeline

```
Producer (Python)
   -> Kafka: energy_raw
   -> NiFi (validate, correct energy_kwh)
   -> Kafka: energy_cleaned
   -> Spark Structured Streaming (this job)
   -> SQL Server: energy_analytics
```

The producer simulates a household with six devices (five consumers and one solar panel). It simulates a
whole day: every 5 real seconds it publishes one reading per device, and the simulated clock moves forward by
5 minutes. The simulated day starts at 06:00 (Africa/Cairo) each time the producer starts.

NiFi validates every reading against the JSON schema, recalculates `energy_kwh` as
`power_w * interval_seconds / 3600000`, publishes valid readings to `energy_cleaned` and invalid ones to
`energy_rejected`.

## 2. Input

JSON readings with the 12 agreed fields (see `docs/data-schema.md`):

| Field | Type | Used by this job |
|---|---|---|
| `schema_version`, `reading_id` | string | validation |
| `timestamp` | ISO 8601 UTC | event time for windows |
| `device_id`, `device_type`, `location` | string | grouping keys |
| `flow_type` | `consumption` or `generation` | grouping key |
| `power_w`, `voltage_v`, `current_a`, `interval_seconds` | number | `power_w` is aggregated |
| `energy_kwh` | number | summed |

## 3. What the job does

1. **Read** the Kafka topic with `readStream`. The message value (bytes) is cast to a string and parsed with
   `from_json` using the agreed schema.
2. **Validate** with `energy_quality.with_validity` (Member 6 helpers). Rows that would violate the database
   constraints (`NOT NULL`, `CHECK`) are dropped.
3. **Aggregate** with `groupBy(window(measured_at, "1 hour"), device_id, device_type, location, flow_type)`:

   | Output column | Aggregation |
   |---|---|
   | `total_energy_kwh` | `sum(energy_kwh)` |
   | `average_power_w` | `avg(power_w)` |
   | `maximum_power_w` | `max(power_w)` |
   | `reading_count` | `count(*)` |

4. **Write** every 10 seconds with `foreachBatch`, calling `db_writer.upsert()` (Member 6) on
   `energy_analytics`.

### Design decisions

| Decision | Reason |
|---|---|
| `flow_type` is a grouping key | solar generation is never mixed with consumption |
| 1-hour window | the producer simulates a day, so hourly windows show peak hours directly. Override with `WINDOW_DURATION` |
| Watermark of 2 minutes | bounds the streaming state kept in memory |
| `update` output mode with `upsert` | a window is re-emitted when new readings change it, and `upsert` updates the existing row instead of violating the primary key `(window_start, window_end, device_id, flow_type)` |
| Checkpoint directory from an environment variable | Spark can restart from the last processed offset, and the path can be changed without editing code |
| Aggregation logic in `aggregate_windows()` | the same function can be tested without Kafka or a database |

## 4. Output table

`energy_analytics` (created by `database/sqlserver/001_init_sqlserver.sql`):

`window_start`, `window_end`, `device_id`, `device_type`, `location`, `flow_type`, `total_energy_kwh`,
`average_power_w`, `maximum_power_w`, `reading_count`, `computed_at`.

Timestamps are stored in UTC (Cairo = UTC+2).

---

# Run guide

## 5. Prerequisites

| Requirement | How to check |
|---|---|
| Docker Desktop running | Engine shows "running" |
| 8 GB RAM or more (NiFi, Kafka, SQL Server and Spark together are heavy) | |
| NiFi flow imported and started (see `nifi/NIFI-Guides.md`) | `energy_cleaned` returns messages (step 7) |
| `db_writer.py` and `energy_quality.py` in `spark/jobs/` | they are part of the repository |
| Internet connection on the first run | Spark downloads the Kafka and SQL Server connectors |

## 6. Configuration

In `.env`, for SQL Server running in Docker (Option B):

```
SQLSERVER_HOST=mssql
SQLSERVER_PASSWORD=<8+ characters with upper case, lower case, a digit and a symbol>
```

Do **not** set `SQLSERVER_PORT`. The Spark container connects to `mssql:1433` inside the Docker network, and
a custom value breaks the connection.

Environment variables read by the job:

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_TOPIC` | `energy_cleaned` | source topic (`energy_raw` to test without NiFi) |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:19092` | Kafka address inside Docker |
| `WINDOW_DURATION` | `1 hour` | aggregation window |
| `STARTING_OFFSETS` | `latest` | used only on the first run (no checkpoint yet) |
| `SPARK_CHECKPOINT_DIR` | `/opt/spark/work-dir/checkpoints/energy-aggregations` | Spark progress |

## 7. Steps

Open PowerShell in the project folder. Shortcut so `-f` and `--profile` are not needed on every command:

```powershell
$env:COMPOSE_FILE="compose.yaml;compose.sqlserver.yaml"
$env:COMPOSE_PROFILES="mssql"
```

If SQL Server runs on Windows (Option A), skip the `COMPOSE_PROFILES` line.

**Step 1. Start the services**

```powershell
docker compose up -d kafka mssql spark producer nifi
```

On a slow machine Kafka may be reported `unhealthy` because its healthcheck starts a JVM every 10 seconds.
Check that Kafka is `Up` with `docker compose ps`, then start the rest without waiting for the healthcheck:

```powershell
docker compose up -d --no-deps kafka-topics-init producer spark
```

**Step 2. Start NiFi and the flow**

Open `https://localhost:8443/nifi`, import `nifi/flows/NiFi_Flow.json`, enable the three controller services
and start the processors as described in `nifi/NIFI-Guides.md`. NiFi can take 10 to 15 minutes to start on a
small machine. Check with:

```powershell
docker compose logs nifi --since 30m | findstr /i "Started Server"
```

**Step 3. Check that `energy_cleaned` has data**

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy_cleaned --from-beginning --max-messages 3 --timeout-ms 15000
```

Three JSON messages should be printed.

**Step 4. Create the tables** (wait about 30 seconds after `mssql` starts)

```powershell
Get-Content database\sqlserver\001_init_sqlserver.sql | docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "<password>" -C
```

**Step 5. Optional: reset the results before a clean demo**

The producer restarts its simulated day at 06:00 every time it starts, so repeated runs overlap.

```powershell
docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "<password>" -C -d energy_db -Q "TRUNCATE TABLE dbo.energy_analytics"
docker compose exec spark rm -rf /tmp/checkpoints/energy-aggregations
```

**Step 6. Run the job**

```powershell
docker compose exec -e SPARK_CHECKPOINT_DIR=/tmp/checkpoints/energy-aggregations spark /opt/spark/bin/spark-submit --master 'local[*]' --conf spark.jars.ivy=/tmp/.ivy2 --driver-java-options "-Duser.timezone=UTC" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11 /opt/spark/work-dir/jobs/energy_aggregations.py
```

On a machine with little memory add `--driver-memory 1g --conf spark.sql.shuffle.partitions=4` after `--master 'local[*]'`.
To test without NiFi, add `-e KAFKA_TOPIC=energy_raw` next to `-e SPARK_CHECKPOINT_DIR=...`.

Expected output:

```
Reading energy_cleaned, aggregating into energy_analytics...
batch 0: ... rows upserted into energy_analytics
batch 1: ... rows upserted into energy_analytics
```

The job is a streaming query and runs until stopped. Leave the window open and stop it with `Ctrl+C`.
`WARN` lines such as `state for version ... doesn't exist` and `Current batch is falling behind` are normal on a small machine.

## 8. Verify the results

Use a second PowerShell window (set the two environment variables from the beginning of step 7 again).

Consumption per device type:

```powershell
docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "<password>" -C -d energy_db -Q "SELECT device_type, SUM(total_energy_kwh) AS total_kwh FROM dbo.energy_analytics WHERE flow_type='consumption' GROUP BY device_type ORDER BY total_kwh DESC"
```

Peak hours:

```powershell
docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "<password>" -C -d energy_db -Q "SELECT window_start, SUM(total_energy_kwh) AS total_kwh FROM dbo.energy_analytics WHERE flow_type='consumption' GROUP BY window_start ORDER BY total_kwh DESC"
```

Expected result:

- `air_conditioner` has the highest consumption by a wide margin, followed by `computer` and `refrigerator`,
  and then `tv` and `lights`.
- Consumption is highest from midday to the afternoon and lowest during the night.
- `solar_panel` appears only with `flow_type = generation` and never in the consumption queries.
- The last windows can be lower than the others while the simulated day is still running.

## 9. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `mkdir of file:/opt/spark/work-dir/checkpoints/... failed` | Spark cannot write to the default checkpoint folder. Use `-e SPARK_CHECKPOINT_DIR=/tmp/checkpoints/<name>` |
| `/nonexistent/.ivy2... No such file or directory` | Add `--conf spark.jars.ivy=/tmp/.ivy2` |
| `can't open file '/opt/spark/work-dir/jobs/energy_aggregations.py'` | The file is not in `spark/jobs/` on the host. Check with `docker compose exec spark ls /opt/spark/work-dir/jobs` |
| The job cannot connect to SQL Server | Remove `SQLSERVER_PORT` from `.env`, then `docker compose up -d --no-deps mssql spark` |
| `kafka ... unhealthy` | See step 1: check `docker compose ps`, then use `--no-deps` |
| `batch 0: 0 rows` or no batches | `energy_cleaned` is empty. Check NiFi and the producer (step 3) |
| `ERR_CONNECTION_CLOSED` for NiFi | NiFi is still starting. Wait and check the logs for `Started Server` |
| Docker returns `500 Internal Server Error` | Quit Docker Desktop, run `wsl --shutdown`, start Docker Desktop and wait for it to be ready |
| The table is empty | Wait a minute or two. The first batch is slow on a small machine |

## 10. Notes

- Results are stored in the SQL Server of the machine that runs the job. Every person who runs the job has
  their own copy of `energy_analytics`.
- The checkpoint is stored in `/tmp` inside the Spark container. It is removed when the container is
  recreated. Results already written to SQL Server are kept.
- Do not use `docker compose down -v`: it deletes the volumes, including the database.
- Never commit `.env`. It contains passwords.






حط ملف energy_aggregations.py في فولدر spark/jobs/ (جنب energy_quality.py و db_writer.py)، وافتح PowerShell جوه فولدر المشروع ونفّذ الأوامر دي بالترتيب:

1. تفعيل ملفات SQL Server:

PowerShell
$env:COMPOSE_FILE="compose.yaml;compose.sqlserver.yaml"
$env:COMPOSE_PROFILES="mssql"
2. التأكد إن توبيك energy_cleaned شغال وفيه داتا من NiFi:

PowerShell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy_cleaned --from-beginning --max-messages 3 --timeout-ms 15000
(المفروض يطبع 3 رسائل JSON)

3. إنشاء جدول energy_analytics في SQL Server (استبدل <password> بباسورد SQL Server اللي في .env):

PowerShell
Get-Content database\sqlserver\001_init_sqlserver.sql | docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "<password>" -C
4. تشغيل كود التجميع (Spark Streaming Job):

PowerShell
docker compose exec -e SPARK_CHECKPOINT_DIR=/tmp/checkpoints/energy-aggregations spark /opt/spark/bin/spark-submit --master 'local[*]' --conf spark.jars.ivy=/tmp/.ivy2 --driver-java-options "-Duser.timezone=UTC" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11 /opt/spark/work-dir/jobs/energy_aggregations.py
(سيب التيرمينال ده مفتوح، هيطبع Reading energy_cleaned... وبعدها batch 0: ... rows upserted into energy_analytics)

5. التأكد إن النتائج اتخزنت في SQL Server (في PowerShell تاني مع نفس متغيرات الخطوة 1):

PowerShell
docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "<password>" -C -d energy_db -Q "SELECT device_type, SUM(total_energy_kwh) AS total_kwh FROM dbo.energy_analytics WHERE flow_type='consumption' GROUP BY device_type ORDER BY total_kwh DESC"
PowerShell
docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "