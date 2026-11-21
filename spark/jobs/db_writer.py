"""Idempotent SQL Server writes from Spark (shared by Member 5 and Member 6).

Why not just `df.write.jdbc(..., mode="append")`?
Spark can re-run a micro-batch after a failure or restart. A plain append would
then hit the primary key and fail the whole batch. Instead each batch is:
  1. written to a staging table (emptied first), then
  2. merged into the real table (UPDATE existing rows if asked, INSERT new rows),
so replaying a batch never duplicates or loses rows.

Connection settings come from environment variables set in compose.sqlserver.yaml:
SQLSERVER_JDBC_URL, SQLSERVER_USER, SQLSERVER_PASSWORD.
"""

import os
from typing import Iterable, Optional

from pyspark.sql import DataFrame, SparkSession

JDBC_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


def _conn_settings() -> tuple:
    return (
        os.environ["SQLSERVER_JDBC_URL"],
        os.environ["SQLSERVER_USER"],
        os.environ["SQLSERVER_PASSWORD"],
    )


def execute_sql(spark: SparkSession, sql: str) -> None:
    """Run one SQL statement on the driver through the JDBC driver Spark loaded.

    Instantiates the driver class directly (not DriverManager), which works with
    jars pulled in by `--packages`.
    """
    url, user, password = _conn_settings()
    jvm = spark._sc._gateway.jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    conn = jvm.com.microsoft.sqlserver.jdbc.SQLServerDriver().connect(url, props)
    try:
        stmt = conn.createStatement()
        try:
            stmt.execute(sql)
        finally:
            stmt.close()
    finally:
        conn.close()


# ---- SQL builders (pure functions, easy to inspect) ---------------------------
def staging_name(table: str) -> str:
    return f"staging_{table}"


def create_staging_sql(table: str, columns: list) -> str:
    """Empty copy of just the written columns (types + NULL/NOT NULL, no PK/defaults)."""
    stg, cols = staging_name(table), ", ".join(columns)
    return f"IF OBJECT_ID(N'dbo.{stg}', N'U') IS NULL SELECT TOP 0 {cols} INTO dbo.{stg} FROM dbo.{table}"


def update_sql(table: str, key_columns: list, update_columns: list) -> str:
    stg = staging_name(table)
    sets = ", ".join(f"t.{c} = s.{c}" for c in update_columns)
    on = " AND ".join(f"t.{c} = s.{c}" for c in key_columns)
    return f"UPDATE t SET {sets} FROM dbo.{table} AS t INNER JOIN dbo.{stg} AS s ON {on}"


def insert_new_sql(table: str, columns: list, key_columns: list) -> str:
    stg = staging_name(table)
    cols = ", ".join(columns)
    s_cols = ", ".join(f"s.{c}" for c in columns)
    on = " AND ".join(f"t.{c} = s.{c}" for c in key_columns)
    return (
        f"INSERT INTO dbo.{table} ({cols}) SELECT {s_cols} FROM dbo.{stg} AS s "
        f"WHERE NOT EXISTS (SELECT 1 FROM dbo.{table} AS t WHERE {on})"
    )


def upsert(
    df: DataFrame,
    table: str,
    columns: Iterable[str],
    key_columns: Iterable[str],
    update_columns: Optional[Iterable[str]] = None,
) -> None:
    """Merge `df` into `table`.

    columns         columns to write (must exist in `df` and in `table`)
    key_columns     the table's PRIMARY KEY columns
    update_columns  None  -> existing rows win (new rows only are inserted)
                    [...] -> existing rows are updated with the new values
                             (use for windowed aggregates that can be re-emitted)
    """
    columns, key_columns = list(columns), list(key_columns)
    spark = df.sparkSession
    url, user, password = _conn_settings()

    # Two rows with the same key in one batch would collide on insert.
    batch = df.select(*columns).dropDuplicates(key_columns)

    execute_sql(spark, create_staging_sql(table, columns))
    (
        batch.write.format("jdbc")
        .option("url", url)
        .option("dbtable", f"dbo.{staging_name(table)}")
        .option("user", user)
        .option("password", password)
        .option("driver", JDBC_DRIVER)
        .option("truncate", "true")  # keep the table, just empty it
        .mode("overwrite")
        .save()
    )

    if update_columns:
        execute_sql(spark, update_sql(table, key_columns, list(update_columns)))
    execute_sql(spark, insert_new_sql(table, columns, key_columns))
