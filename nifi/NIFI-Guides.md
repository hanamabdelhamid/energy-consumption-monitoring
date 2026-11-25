# Apache NiFi – Import, Run & Test Guide

## Real-Time Energy Consumption Monitoring

### 1. Import the Flow

1. Open NiFi: `https://localhost:8443/nifi`
2. Go to the Root Process Group (main canvas).
3. Drag the **Process Group** icon onto the canvas.
4. Click the Upload icon next to the Process Group name.
5. Select `nifi/flows/NiFi_Flow.json`.
6. Complete the import.
7. Double-click the imported Process Group to view the pipeline.

### 2. Enable Controller Services

1. Open the imported Process Group's **Controller Services** configuration.
2. Locate `Kafka3ConnectionService`,JsonRecordSetWriter & JsonTreeReader.
3. Verify its configuration:
4. Click **Enable** to activate the service.Make sure its status is **ENABLED**.

|   |
| - |

If the service cannot be enabled, check that Kafka is running and the configuration is correct.

### 3. Start the Processors

Start the Processors in the following order to ensure downstream components are ready before consuming Kafka messages:

1. `Publish_To_Cleaned`
2. `Publish_To_Rejected`
3. `Update_Energy`
4. `Save_Original_Energy`
5. `Validate_Energy_Formula`
6. `Calculate_Expected_Energy`
7. `Extract_Energy_Fields`
8. `Validate_Json_Schema`
9. `ConsumeKafka` (LAST)

Make sure all Processors are running without configuration errors.

### 4. Test the Pipeline

#### A. Check Producer

Open PowerShell in the project directory:

```powershell
docker compose logs --tail 30 producer
```

Confirm that readings are being published to `energy_raw`.

#### B. Check Cleaned Data

Run:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy_cleaned --from-beginning --timeout-ms 10000
```

Expected result: Valid readings and corrected energy values in JSON format.

#### C. Check Rejected Data

Run:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy_rejected --from-beginning --timeout-ms 10000
```

Expected result: Records that failed JSON Schema validation.

#### D. Test Energy Correction

Run:

```powershell
docker compose exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic energy_raw
```

Paste this test message:

```json
{"schema_version":"1.0","reading_id":"manual-test-001","timestamp":"2026-11-25T14:00:00Z","device_id":"meter-test-001","device_type":"smart_meter","location":"Cairo","flow_type":"consumption","power_w":1000,"voltage_v":220,"current_a":4.54,"interval_seconds":3600,"energy_kwh":2.5}
```

Press Enter.

**Expected calculation:**

```text
energy_kwh = (1000 * 3600) / 3600000
energy_kwh = 1.0 kWh
```

The pipeline should detect that the original value (`2.5`) is incorrect, correct it to `1.0`, and publish the corrected record to `energy_cleaned`.

Verify the result using the Cleaned Data command above.

**Note:** The Kafka consumer commands use `--from-beginning`, so they may display previously stored messages as well as new ones.
