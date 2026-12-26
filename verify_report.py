"""Cross-check a small daily report against the original observations without Spark."""

import argparse
import csv
from collections import defaultdict
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path


def reference(path: Path):
    # Intentionally use a sequential loop, independent of the Spark windows.
    days = defaultdict(list)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, skipinitialspace=True)
        reader.fieldnames = [name.strip() for name in reader.fieldnames or []]
        for row in reader:
            stamp = datetime.strptime(
                row["Local Date"].strip() + " " + row["Local Time"].strip(),
                "%Y/%m/%d %H:%M:%S",
            )
            days[stamp.date().isoformat()].append(
                (
                    stamp,
                    row["Total Carriageway Flow"].strip(),
                    row["Speed Value"].strip(),
                )
            )

    for day, samples in days.items():
        hourly = defaultdict(list)
        speeds = []
        previous = None
        for stamp, flow, speed in sorted(samples):
            if speed:
                previous = Decimal(speed)
            if flow:
                hourly[stamp.hour].append(int(flow))
                if previous is not None:
                    speeds.append(previous)
        hour = max(sorted(hourly), key=lambda h: sum(hourly[h]), default=None)
        peak = hourly.get(hour, [])
        mean = factor = None
        if speeds:
            mean = round_half_up(sum(speeds) / len(speeds), 4)
        if len(peak) == 4 and max(peak):
            factor = round_half_up(Decimal(sum(peak)) / (4 * max(peak)), 6)
        yield (
            (path.name, day),
            {
                "rows": len(samples),
                "valid_flow": sum(map(len, hourly.values())),
                "total_flow": sum(map(sum, hourly.values())) if hourly else None,
                "speed_count": len(speeds),
                "mean_speed": mean,
                "peak_hour": hour,
                "peak_samples": len(peak),
                "peak_flow": sum(peak) if peak else None,
                "phf15": factor,
            },
        )


def round_half_up(value: Decimal, places: int) -> Decimal:
    return value.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)


def verify(files: list[Path], report: Path) -> int:
    expected = {}
    for path in files:
        for key, values in reference(path):
            if key in expected:
                raise ValueError(f"Repeated input for {key}")
            expected[key] = values
    total = len(expected)
    if not total:
        raise ValueError("No observations to compare")
    with report.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            key = row["source"], row["day"]
            if key not in expected:
                raise ValueError(f"Unexpected or duplicate report row for {key}")
            for name, want in expected.pop(key).items():
                got = Decimal(row[name]) if row[name] else None
                if got != want:
                    raise ValueError(f"{key} {name} expected {want}, found {got}")
    if expected:
        raise ValueError(f"Missing report row for {next(iter(expected))}")
    return total


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("files", nargs="+", type=Path)
    cli.add_argument("--report", required=True, type=Path)
    args = cli.parse_args()
    try:
        count = verify(args.files, args.report)
    except (OSError, ValueError, KeyError, ArithmeticError) as error:
        cli.error(str(error))
    print(f"Verified all 9 metrics for {count} file-days.")
