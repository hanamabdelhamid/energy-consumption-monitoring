"""Self-check for energy_quality.py. Needs no Kafka and no database.

Run inside the Spark container:
  docker compose exec spark /opt/spark/bin/spark-submit --master 'local[*]' \
    /opt/spark/work-dir/jobs/test_energy_quality.py
"""

import json

from pyspark.sql import SparkSession

import energy_quality as eq


def reading(rid, **over):
    base = {
        "schema_version": "1.0", "reading_id": rid,
        "timestamp": "2026-11-20T16:00:05.123Z", "device_id": "AC_01",
        "device_type": "air_conditioner", "location": "HOME_01/Living Room",
        "flow_type": "consumption", "power_w": 1500.0, "voltage_v": 220.0,
        "current_a": 6.818, "interval_seconds": 5, "energy_kwh": 0.00208333,
    }
    base.update(over)
    return json.dumps(base)


# (json, expected alert types, stored in energy_readings?)
CASES = {
    "ok":          (reading("ok"), set(), True),
    "ok_nullcur":  (reading("ok_nullcur", current_a=None), set(), True),
    "spike_high":  (reading("spike_high", power_w=2500.0, current_a=11.364, energy_kwh=0.00347222), {"power_spike"}, True),
    "spike_crit":  (reading("spike_crit", power_w=9000.0, current_a=40.909, energy_kwh=0.0125), {"power_spike"}, True),
    "volt_low":    (reading("volt_low", voltage_v=180.0, current_a=8.333), {"voltage_out_of_range"}, True),
    "volt_very_low": (reading("volt_very_low", voltage_v=150.0, current_a=10.0), {"voltage_out_of_range"}, True),
    "volt_zero":   (reading("volt_zero", voltage_v=0.0, current_a=None), {"voltage_out_of_range"}, True),
    "energy_bad":  (reading("energy_bad", energy_kwh=0.5), {"energy_mismatch"}, True),
    "current_bad": (reading("current_bad", current_a=20.0), {"current_mismatch"}, True),
    "neg_power":   (reading("neg_power", power_w=-5.0), {"invalid_reading"}, False),
    "bad_flow":    (reading("bad_flow", flow_type="consumed"), {"invalid_reading"}, False),
    "bad_ts":      (reading("bad_ts", timestamp="yesterday"), {"invalid_reading"}, False),
    "no_device":   (reading("no_device", device_id=None), {"invalid_reading"}, False),
    "unknown_dev": (reading("unknown_dev", device_type="toaster", power_w=5000.0, current_a=22.727, energy_kwh=0.00694444), set(), True),
    "not_json":    ("this is not json", {"invalid_reading"}, False),
}


def main():
    spark = (SparkSession.builder.appName("test-energy-quality")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.createDataFrame([(j,) for j, _, _ in CASES.values()], ["value"])
    validated = eq.with_validity(eq.parse_readings(df))
    validated.cache()

    stored = {r.reading_id for r in eq.valid_readings(validated).collect()}
    alerts = {}
    for r in eq.build_alerts(validated).collect():
        key = r.reading_id or "not_json"
        alerts.setdefault(key, set()).add(r.alert_type)

    failures = []
    for name, (_, want_alerts, want_stored) in CASES.items():
        got_alerts = alerts.get(name, set())
        got_stored = name in stored
        if got_alerts != want_alerts or got_stored != want_stored:
            failures.append(f"{name}: alerts {got_alerts} (want {want_alerts}), stored {got_stored} (want {want_stored})")

    # severities + table-constraint safety
    sev = {r.reading_id: r.severity for r in eq.build_alerts(validated).collect() if r.alert_type in ("power_spike", "voltage_out_of_range")}
    for rid, want in {"spike_high": "high", "spike_crit": "critical", "volt_low": "medium", "volt_very_low": "high", "volt_zero": "critical"}.items():
        if sev.get(rid) != want:
            failures.append(f"severity {rid}: {sev.get(rid)} (want {want})")
    neg = [r for r in eq.build_alerts(validated).collect() if r.reading_id == "neg_power"][0]
    if neg.observed_power_w is not None:
        failures.append("negative power must not be copied into energy_alerts.observed_power_w")

    eq.build_alerts(validated).show(truncate=60)
    print("FAILED:\n  " + "\n  ".join(failures) if failures else "ALL CHECKS PASSED")
    spark.stop()
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()
