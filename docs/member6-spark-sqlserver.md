# Member 6 — anomaly detection and Spark → SQL Server

Pipeline stage: `energy_cleaned` (Kafka) → Spark → `energy_readings` + `energy_alerts` (SQL Server, viewed in SSMS).

## Files
| File | Purpose |
|---|---|
| `database/sqlserver/001_init_sqlserver.sql` | T-SQL schema (creates `energy_db` + 3 tables). Run once in SSMS |
| `compose.sqlserver.yaml` | Compose override: gives the Spark container the SQL Server connection |
| `spark/jobs/energy_to_sqlserver.py` | The streaming job (run this) |
| `spark/jobs/energy_quality.py` | Parsing, validation, anomaly rules |
| `spark/jobs/db_writer.py` | `upsert()` — replay-safe writes; Member 5 reuses it for `energy_analytics` |
| `spark/jobs/test_energy_quality.py` | Self-check of the rules (no Kafka / database needed) |
| `tests/anomalous-readings.jsonl` | Hand-made bad readings for the end-to-end test |

## 1. Prepare SQL Server
1. In SSMS connect to your instance, open `001_init_sqlserver.sql`, press **Execute**.
2. The Spark container can only log in with a **SQL login** (user + password), not Windows authentication.
   If you use `sa`: SSMS → server Properties → Security → **SQL Server and Windows Authentication mode**, restart the service, and make sure the `sa` login is enabled with a password.
3. If SQL Server is installed on your PC (Option A): SQL Server Configuration Manager → Network Configuration → TCP/IP **Enabled**, port **1433**, restart the service. Allow port 1433 in Windows Firewall.
4. Put in `.env`:  `SQLSERVER_PASSWORD=<your password>`  (and `SQLSERVER_USER=` if not `sa`).
   Option B (SQL Server in Docker instead): also `SQLSERVER_HOST=mssql`, start with `--profile mssql`, then connect SSMS to `localhost,1433` and run the script. The password needs 8+ chars with upper, lower, digit and symbol.

## 2. Start and run
```powershell
docker compose -f compose.yaml -f compose.sqlserver.yaml up -d --build

# optional rules self-check
docker compose -f compose.yaml -f compose.sqlserver.yaml exec spark /opt/spark/bin/spark-submit --master 'local[*]' /opt/spark/work-dir/jobs/test_energy_quality.py

# the job (one line)
docker compose -f compose.yaml -f compose.sqlserver.yaml exec spark /opt/spark/bin/spark-submit --master 'local[*]' --conf spark.ui.bindAddress=0.0.0.0 --driver-java-options "-Duser.timezone=UTC" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11 /opt/spark/work-dir/jobs/energy_to_sqlserver.py
```
`-Duser.timezone=UTC` matters: SQL Server `DATETIME2` has no time zone, so the JVM must be in UTC to store UTC.

## 3. End-to-end test (no NiFi needed)
```powershell
Get-Content tests/anomalous-readings.jsonl | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:19092 --topic energy_cleaned
```
Then in SSMS:
```sql
USE energy_db;
SELECT reading_id, alert_type, severity, message FROM dbo.energy_alerts ORDER BY detected_at DESC;
SELECT COUNT(*) AS test_rows FROM dbo.energy_readings WHERE reading_id LIKE 'TEST[_]%';
```
Expected: alerts `power_spike` (critical), `voltage_out_of_range` (critical), `energy_mismatch` (medium), plus two `invalid_reading`
(TEST_NEGPOWER and the non-JSON line). `energy_readings` has 4 TEST rows (not TEST_NEGPOWER). Sending the file again adds nothing.

## Anomaly rules
| Type | Condition | Severity |
|---|---|---|
| `power_spike` | `power_w` > 125% of the device type's expected max | high; critical above 200% |
| `voltage_out_of_range` | `voltage_v` outside 220 V ±10% | medium; high outside ±20%; critical at 0 V with power > 0 |
| `energy_mismatch` | `energy_kwh` ≠ `power_w × interval_seconds / 3,600,000` (1% + 1e-6) | medium |
| `current_mismatch` | `current_a` present and ≠ `power_w / voltage_v` (5%) | low |
| `invalid_reading` | missing/negative field, bad `flow_type`/timestamp, not JSON | high |

`invalid_reading` rows are not inserted into `energy_readings` (they would violate its constraints); they only create an alert.
Expected max power per device type is `MAX_POWER_W` in `energy_quality.py`; keep it equal to the producer's `DEVICES`.

## Notes
* `staging_energy_*` tables are created automatically by the job; ignore them.
* Checkpoint: `/opt/spark/work-dir/checkpoints/energy-to-sqlserver` — delete it to reprocess from the start.
* PostgreSQL stays in the compose file but is unused by this job.
