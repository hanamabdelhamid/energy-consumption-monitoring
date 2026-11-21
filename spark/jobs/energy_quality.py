"""Parsing, validation and anomaly rules for energy readings (Member 6).

Pure DataFrame logic: no Kafka and no database in this file, so it can be
tested on its own (see test_energy_quality.py).

Column names follow docs/data-schema.md and database/sqlserver/001_init_sqlserver.sql.
"""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

READING_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), True),
        StructField("reading_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("location", StringType(), True),
        StructField("flow_type", StringType(), True),
        StructField("power_w", DoubleType(), True),
        StructField("voltage_v", DoubleType(), True),
        StructField("current_a", DoubleType(), True),
        StructField("interval_seconds", IntegerType(), True),
        StructField("energy_kwh", DoubleType(), True),
    ]
)

# ---------------------------------------------------------------- thresholds
# Expected maximum power per device type. These mirror the producer's
# DEVICES list (producer/src/main.py). Keep them in sync with Member 1.
MAX_POWER_W = {
    "air_conditioner": 1800.0,
    "refrigerator": 250.0,
    "tv": 180.0,
    "lights": 120.0,
    "computer": 300.0,
    "solar_panel": 1200.0,
}
POWER_HIGH_FACTOR = 1.25      # above 125% of expected max   -> high
POWER_CRITICAL_FACTOR = 2.0   # above 200% of expected max   -> critical

NOMINAL_VOLTAGE_V = 220.0
VOLTAGE_MEDIUM_TOL = 0.10     # outside 220 +/- 10%  -> medium
VOLTAGE_HIGH_TOL = 0.20       # outside 220 +/- 20%  -> high (0 V -> critical)

ENERGY_ABS_TOL_KWH = 1e-6     # energy_kwh vs power_w * interval / 3,600,000
ENERGY_REL_TOL = 0.01
CURRENT_ABS_TOL_A = 0.01      # current_a vs power_w / voltage_v
CURRENT_REL_TOL = 0.05

VALID_FLOW_TYPES = ["consumption", "generation"]

READING_COLUMNS = [
    "reading_id", "schema_version", "measured_at", "device_id", "device_type",
    "location", "flow_type", "power_w", "voltage_v", "current_a",
    "interval_seconds", "energy_kwh",
]
ALERT_COLUMNS = [
    "alert_id", "reading_id", "detected_at", "device_id", "device_type",
    "alert_type", "severity", "message", "observed_power_w", "baseline_power_w",
]


# ------------------------------------------------------------------- parsing
def parse_readings(df: DataFrame, json_col: str = "value") -> DataFrame:
    """Turn a DataFrame with a JSON string column into typed reading columns.

    Adds `raw` (original JSON) and `measured_at` (timestamp, null if the
    string is not a valid timestamp). Spark 4 runs in ANSI mode, where a plain
    cast of a bad string throws, so try_to_timestamp is used on purpose.
    """
    return (
        df.select(F.col(json_col).alias("raw"))
        .withColumn("r", F.from_json("raw", READING_SCHEMA))
        .select("raw", "r.*")
        .withColumn("measured_at", F.try_to_timestamp(F.col("timestamp")))
    )


def _invalid_reasons(c=F.col) -> "F.Column":
    """Comma separated reasons why a row cannot be stored (null if none)."""
    reasons = F.concat_ws(
        ", ",
        F.when(c("reading_id").isNull() | (F.trim(c("reading_id")) == ""), F.lit("reading_id missing")),
        F.when(c("schema_version").isNull(), F.lit("schema_version missing")),
        F.when(c("measured_at").isNull(), F.lit("timestamp missing or not ISO 8601")),
        F.when(c("device_id").isNull(), F.lit("device_id missing")),
        F.when(c("device_type").isNull(), F.lit("device_type missing")),
        F.when(c("location").isNull(), F.lit("location missing")),
        F.when(~F.coalesce(c("flow_type").isin(VALID_FLOW_TYPES), F.lit(False)),
               F.lit("flow_type not consumption/generation")),
        F.when(c("power_w").isNull() | (c("power_w") < 0), F.lit("power_w missing or negative")),
        F.when(c("voltage_v").isNull() | (c("voltage_v") < 0), F.lit("voltage_v missing or negative")),
        F.when(c("current_a") < 0, F.lit("current_a negative")),
        F.when(c("interval_seconds").isNull() | (c("interval_seconds") <= 0),
               F.lit("interval_seconds missing or <= 0")),
        F.when(c("energy_kwh").isNull() | (c("energy_kwh") < 0), F.lit("energy_kwh missing or negative")),
    )
    return F.when(reasons == "", F.lit(None)).otherwise(reasons)


def with_validity(parsed: DataFrame) -> DataFrame:
    """Add `invalid_reason` (null means the row satisfies every DB constraint)."""
    return parsed.withColumn("invalid_reason", _invalid_reasons())


def valid_readings(validated: DataFrame) -> DataFrame:
    """Rows safe to insert into energy_readings, one per reading_id."""
    return (
        validated.filter(F.col("invalid_reason").isNull())
        .select(*READING_COLUMNS)
        .dropDuplicates(["reading_id"])
    )


# ------------------------------------------------------------------- anomalies
def _max_power_expr() -> "F.Column":
    pairs = [x for kv in MAX_POWER_W.items() for x in (F.lit(kv[0]), F.lit(kv[1]))]
    return F.create_map(*pairs)[F.col("device_type")]


def _alert(df: DataFrame, cond, alert_type: str, severity, message, baseline=None) -> DataFrame:
    """Build alert rows for the rows of `df` where `cond` is true."""
    sev = severity if not isinstance(severity, str) else F.lit(severity)
    return df.filter(F.coalesce(cond, F.lit(False))).select(
        F.sha2(
            F.concat_ws("|", F.coalesce(F.col("reading_id"), F.col("raw")), F.lit(alert_type)), 256
        ).alias("alert_id"),
        F.col("reading_id"),
        F.current_timestamp().alias("detected_at"),
        F.coalesce(F.col("device_id"), F.lit("UNKNOWN")).alias("device_id"),
        F.coalesce(F.col("device_type"), F.lit("UNKNOWN")).alias("device_type"),
        F.lit(alert_type).alias("alert_type"),
        sev.alias("severity"),
        message.alias("message"),
        F.when(F.col("power_w") >= 0, F.col("power_w")).alias("observed_power_w"),
        (baseline if baseline is not None else F.lit(None).cast("double")).alias("baseline_power_w"),
    )


def build_alerts(validated: DataFrame) -> DataFrame:
    """All alerts for a validated batch (output of with_validity)."""
    d = validated.withColumn("max_power_w", _max_power_expr())
    ok = F.col("invalid_reason").isNull()  # numeric rules only on well-formed rows
    p, v, i = F.col("power_w"), F.col("voltage_v"), F.col("current_a")

    # 1. unusable / malformed message
    invalid = _alert(
        d, F.col("invalid_reason").isNotNull(), "invalid_reading", "high",
        F.concat(F.lit("Reading rejected: "), F.col("invalid_reason")),
    )

    # 2. power far above what this device type normally draws/produces
    mx = F.col("max_power_w")
    spike = _alert(
        d, ok & (p > mx * POWER_HIGH_FACTOR), "power_spike",
        F.when(p > mx * POWER_CRITICAL_FACTOR, F.lit("critical")).otherwise(F.lit("high")),
        F.format_string("power_w %.1f W exceeds expected max %.1f W for %s",
                        p, mx, F.col("device_type")),
        baseline=mx,
    )

    # 3. voltage outside the allowed band around 220 V
    lo_m, hi_m = NOMINAL_VOLTAGE_V * (1 - VOLTAGE_MEDIUM_TOL), NOMINAL_VOLTAGE_V * (1 + VOLTAGE_MEDIUM_TOL)
    lo_h, hi_h = NOMINAL_VOLTAGE_V * (1 - VOLTAGE_HIGH_TOL), NOMINAL_VOLTAGE_V * (1 + VOLTAGE_HIGH_TOL)
    volt = _alert(
        d, ok & ((v < lo_m) | (v > hi_m)), "voltage_out_of_range",
        F.when((v == 0) & (p > 0), F.lit("critical"))
         .when((v < lo_h) | (v > hi_h), F.lit("high"))
         .otherwise(F.lit("medium")),
        F.format_string("voltage_v %.1f V outside %.0f-%.0f V", v, F.lit(lo_m), F.lit(hi_m)),
    )

    # 4. energy_kwh must equal power_w * interval_seconds / 3,600,000
    expected_kwh = p * F.col("interval_seconds") / 3_600_000.0
    energy = _alert(
        d, ok & (F.abs(F.col("energy_kwh") - expected_kwh) > ENERGY_ABS_TOL_KWH + ENERGY_REL_TOL * expected_kwh),
        "energy_mismatch", "medium",
        F.format_string("energy_kwh %.8f differs from power*interval = %.8f",
                        F.col("energy_kwh"), expected_kwh),
    )

    # 5. current_a (when present) should be about power_w / voltage_v
    expected_a = F.when(v > 0, p / v)
    current = _alert(
        d, ok & i.isNotNull() & (v > 0) & (F.abs(i - expected_a) > F.greatest(F.lit(CURRENT_ABS_TOL_A), F.lit(CURRENT_REL_TOL) * expected_a)),
        "current_mismatch", "low",
        F.format_string("current_a %.3f A differs from power/voltage = %.3f A", i, expected_a),
    )

    return (
        invalid.unionByName(spike).unionByName(volt)
        .unionByName(energy).unionByName(current)
        .select(*ALERT_COLUMNS)
        .dropDuplicates(["alert_id"])
    )
