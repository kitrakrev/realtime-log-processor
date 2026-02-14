"""Spark batch jobs for daily and weekly log aggregation rollups."""
from __future__ import annotations

from pyspark.sql import SparkSession

from .spark_config import SparkConfig


def create_spark_session(config: SparkConfig = SparkConfig()) -> SparkSession:
    """Create and return a configured SparkSession."""
    return (
        SparkSession.builder
        .master(config.MASTER)
        .appName(config.APP_NAME)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )


def daily_rollup(spark: SparkSession, config: SparkConfig, date_str: str) -> dict:
    """Aggregate logs for a single day.

    Parameters
    ----------
    spark : SparkSession
    config : SparkConfig
    date_str : str  – ISO date, e.g. "2026-02-14"

    Returns
    -------
    dict with ``status`` and ``rows_written``.
    """
    query = (
        f"(SELECT level, count(*) AS cnt, min(timestamp) AS first_seen, "
        f"max(timestamp) AS last_seen "
        f"FROM logs WHERE timestamp::date = '{date_str}' "
        f"GROUP BY level) AS daily"
    )
    df = spark.read.jdbc(
        url=config.DATABASE_URL,
        table=query,
        properties=config.PG_PROPERTIES,
    )
    row_count = df.count()

    df.write.jdbc(
        url=config.DATABASE_URL,
        table="daily_rollup",
        mode="append",
        properties=config.PG_PROPERTIES,
    )

    return {"status": "ok", "date": date_str, "rows_written": row_count}


def weekly_rollup(spark: SparkSession, config: SparkConfig, week_start: str) -> dict:
    """Aggregate logs for a 7-day window starting at *week_start*.

    Parameters
    ----------
    spark : SparkSession
    config : SparkConfig
    week_start : str  – ISO date for the Monday of the target week.

    Returns
    -------
    dict with ``status`` and ``rows_written``.
    """
    query = (
        f"(SELECT level, count(*) AS cnt, min(timestamp) AS first_seen, "
        f"max(timestamp) AS last_seen "
        f"FROM logs WHERE timestamp::date >= '{week_start}' "
        f"AND timestamp::date < ('{week_start}'::date + INTERVAL '7 days') "
        f"GROUP BY level) AS weekly"
    )
    df = spark.read.jdbc(
        url=config.DATABASE_URL,
        table=query,
        properties=config.PG_PROPERTIES,
    )
    row_count = df.count()

    df.write.jdbc(
        url=config.DATABASE_URL,
        table="weekly_rollup",
        mode="append",
        properties=config.PG_PROPERTIES,
    )

    return {"status": "ok", "week_start": week_start, "rows_written": row_count}


def historical_reaggregation(
    spark: SparkSession,
    config: SparkConfig,
    start_date: str,
    end_date: str,
) -> dict:
    """Re-aggregate logs over an arbitrary date range.

    Parameters
    ----------
    spark : SparkSession
    config : SparkConfig
    start_date : str – inclusive ISO date
    end_date : str   – exclusive ISO date

    Returns
    -------
    dict with ``status`` and ``rows_written``.
    """
    query = (
        f"(SELECT level, timestamp::date AS log_date, count(*) AS cnt, "
        f"min(timestamp) AS first_seen, max(timestamp) AS last_seen "
        f"FROM logs WHERE timestamp::date >= '{start_date}' "
        f"AND timestamp::date < '{end_date}' "
        f"GROUP BY level, timestamp::date) AS historical"
    )
    df = spark.read.jdbc(
        url=config.DATABASE_URL,
        table=query,
        properties=config.PG_PROPERTIES,
    )
    row_count = df.count()

    df.write.jdbc(
        url=config.DATABASE_URL,
        table="historical_rollup",
        mode="append",
        properties=config.PG_PROPERTIES,
    )

    return {
        "status": "ok",
        "start_date": start_date,
        "end_date": end_date,
        "rows_written": row_count,
    }
