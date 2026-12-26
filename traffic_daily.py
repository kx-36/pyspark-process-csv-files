"""Summarise local quarter-hour traffic CSVs, keeping each file and date separate."""

import argparse
import csv
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

REQUIRED = ("Local Date", "Local Time", "Total Carriageway Flow", "Speed Value")
KEY = ["source", "day"]


def session() -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName("daily-traffic")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_inputs(spark: SparkSession, paths: list[Path]) -> DataFrame:
    """Allow additional columns, but do not merge equal names from different folders."""
    if not paths or len({p.name for p in paths}) != len(paths):
        raise ValueError("Supply at least one file and use distinct file names")
    combined = None
    for path in paths:
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle)
            names = [name.strip() for name in next(reader, [])]
            if len({n.casefold() for n in names}) != len(names) or not set(
                REQUIRED
            ) <= set(names):
                raise ValueError(
                    f"{path.name} needs unique headers including {REQUIRED}"
                )
            if not any(row for row in reader):
                raise ValueError(f"{path.name} has no data rows")
        frame = spark.read.csv(str(path.resolve()), header=True, mode="FAILFAST").toDF(
            *names
        )
        fields = [
            F.trim(name).alias(alias)
            for name, alias in zip(REQUIRED, ("d", "t", "f", "s"))
        ]
        part = frame.select(F.lit(path.name).alias("source"), *fields)
        combined = part if combined is None else combined.unionByName(part)
    return combined


def summarize(data: DataFrame) -> DataFrame:
    """One result per input file and calendar day. Reject ambiguous time slots."""
    parsed = data.select(
        "*",
        F.try_to_timestamp("d", F.lit("yyyy/M/d")).cast("date").alias("day"),
        F.expr("try_cast(split(t, ':')[0] as int)").alias("hour"),
        F.expr("try_cast(split(t, ':')[1] as int) div 15").alias("quarter"),
        F.expr("try_cast(f as int)").alias("flow"),
        F.expr("try_cast(s as decimal(12,6))").alias("speed"),
    )
    invalid = (
        F.col("day").isNull()
        | ~F.coalesce("t", F.lit("")).rlike(r"^([01]?\d|2[0-3]):[0-5]\d:[0-5]\d$")
        | ((F.col("f") != "") & (~F.col("f").rlike(r"^\d+$") | F.col("flow").isNull()))
        | (
            (F.col("s") != "")
            & (~F.col("s").rlike(r"^\d+(\.\d{1,6})?$") | F.col("speed").isNull())
        )
    )
    slots = parsed.groupBy(*KEY, "hour", "quarter").agg(
        F.count("*").alias("n"), F.max(invalid.cast("int")).alias("invalid")
    )
    bad = slots.where("invalid = 1 OR n > 1").first()
    if bad:
        reason = (
            "invalid date, time, flow or speed"
            if bad.invalid
            else "duplicate quarter-hour"
        )
        raise ValueError(f"{bad.source} has {reason} on {bad.day}, hour {bad.hour}")

    # A missing flow does not erase a speed observation. Fill first, then mask.
    order = (
        Window.partitionBy(*KEY)
        .orderBy("hour", "quarter")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    filled = parsed.withColumn("filled", F.last("speed", ignorenulls=True).over(order))
    speed = F.when(F.col("flow").isNotNull(), F.col("filled"))
    hourly = filled.groupBy(*KEY, "hour").agg(
        F.count("*").alias("samples"),
        F.count("flow").alias("flows"),
        F.sum("flow").alias("volume"),
        F.max("flow").alias("largest"),
        F.sum(speed).alias("speeds"),
        F.count(speed).alias("measured"),
    )
    day = Window.partitionBy(*KEY)
    peak = day.orderBy(F.desc_nulls_last("volume"), "hour")
    daily = hourly.select(
        "*",
        F.sum("samples").over(day).alias("rows"),
        F.sum("flows").over(day).alias("valid_flow"),
        F.sum("volume").over(day).alias("total_flow"),
        F.sum("speeds").over(day).alias("speed_sum"),
        F.sum("measured").over(day).alias("speed_count"),
        F.row_number().over(peak).alias("rank"),
    )
    # A day has at most 96 samples. Keep enough decimal places through
    # division to round halfway cases consistently across partitions.
    return (
        daily.where("rank = 1")
        .select(
            *KEY,
            "rows",
            "valid_flow",
            "total_flow",
            "speed_count",
            F.when(
                F.col("speed_count") > 0,
                F.round(
                    F.col("speed_sum").cast("decimal(15,6)")
                    / F.col("speed_count").cast("decimal(2,0)"),
                    4,
                ),
            ).alias("mean_speed"),
            F.when(F.col("flows") > 0, F.col("hour")).alias("peak_hour"),
            F.col("flows").alias("peak_samples"),
            F.col("volume").alias("peak_flow"),
            F.when(
                (F.col("flows") == 4) & (F.col("largest") > 0),
                F.round(
                    F.col("volume").cast("decimal(12,0)")
                    / (4 * F.col("largest").cast("long")).cast("decimal(18,0)"),
                    6,
                ),
            ).alias("phf15"),
        )
        .orderBy(*KEY)
    )


def write_report(frame: DataFrame, path: Path) -> None:
    rows = frame.collect()  # Only the daily aggregates for this local example.
    with path.open("x", encoding="utf-8", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(frame.columns)
        writer.writerows(rows)


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("files", nargs="+", type=Path)
    cli.add_argument("--out", type=Path, required=True, help="New local CSV file")
    args = cli.parse_args()
    if args.out.exists():
        cli.error(f"{args.out} already exists")
    spark = session()
    try:
        write_report(summarize(read_inputs(spark, args.files)), args.out)
    except (ValueError, OSError) as exc:
        cli.error(str(exc))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
