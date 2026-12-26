"""Small local checks. No archive, Hadoop cluster or notebook kernel required."""

import csv
import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from traffic_daily import REQUIRED, read_inputs, session, summarize, write_report
from verify_report import verify

SAMPLE = Path(__file__).parent / "examples" / "traffic.csv"


class TrafficTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, *rows):
        return self.spark.createDataFrame(
            rows, "source string, d string, t string, f string, s string"
        )

    def test_tie_fill_and_incomplete_hour(self):
        # The CSV is deliberately out of order. One missing flow precedes
        # a missing speed on day two. A speed must not carry over midnight.
        report = summarize(read_inputs(self.spark, [SAMPLE]))
        with TemporaryDirectory() as directory:
            target = Path(directory) / "result.csv"
            write_report(report, target)
            with target.open(newline="") as handle:
                first, second = list(csv.DictReader(handle))
            self.assertEqual(first["day"], "2019-08-01")
            self.assertEqual(first["total_flow"], "200")
            self.assertEqual(first["peak_hour"], "9")
            self.assertEqual(Decimal(first["mean_speed"]), Decimal("67.5"))
            self.assertEqual(Decimal(first["phf15"]), Decimal("0.625"))
            self.assertEqual(second["speed_count"], "2")
            self.assertEqual(Decimal(second["mean_speed"]), Decimal(45))
            self.assertEqual(second["valid_flow"], "3")
            self.assertEqual(second["peak_samples"], "3")
            self.assertEqual(second["phf15"], "")
            before = target.read_bytes()
            with self.assertRaises(FileExistsError):
                write_report(report, target)
            self.assertEqual(target.read_bytes(), before)
            self.assertEqual(verify([SAMPLE], target), 2)
            target.write_bytes(before.replace(b",200,", b",201,"))
            with self.assertRaisesRegex(ValueError, "total_flow"):
                verify([SAMPLE], target)
            target.write_bytes(before.splitlines(keepends=True)[0])
            with self.assertRaisesRegex(ValueError, "Missing report row"):
                verify([SAMPLE], target)

    def test_isolation_missing_zero_and_halfway_rounding(self):
        data = self.frame(
            ("a", "2019/8/3", "0:13:00", "1", "66.29"),
            ("a", "2019/8/3", "0:25:00", "2", "66.2975"),
            ("b", "2019/8/3", "0:13:00", None, "80"),
            *(
                ("c", "2019/8/3", f"0:{minute}:00", "0", None)
                for minute in (14, 29, 44, 59)
            ),
        )
        a, b, c = summarize(data).collect()
        self.assertEqual(a.mean_speed, Decimal("66.2938"))
        self.assertEqual(a.total_flow, 3)
        self.assertIsNone(b.peak_hour)
        self.assertIsNone(b.total_flow)
        self.assertEqual(c.peak_samples, 4)
        self.assertEqual(c.total_flow, 0)
        self.assertIsNone(c.phf15)
        self.assertIsNone(c.mean_speed)

    def test_duplicate_quarter(self):
        with self.assertRaisesRegex(ValueError, "duplicate quarter-hour"):
            summarize(
                self.frame(
                    ("a", "2019/8/1", "8:01:00", "20", "22"),
                    ("a", "2019/08/01", "08:14:00", "12", "12"),
                )
            )

    def test_reject_malformed_nonempty_values(self):
        for values in [
            ("2019/2/29", "9:14:00", "1", "10"),
            ("2019/8/1", "24:00:00", "1", "10"),
            ("2019/8/1", "0:14:00", "3.5", "10"),
            ("2019/8/1", "0:14:00", "1", "NaN"),
            ("2019/8/1", "0:14:00", "-1", "10"),
            ("2019/8/1", "0:14:00", "1", "0.1234567"),
        ]:
            with (
                self.subTest(values=values),
                self.assertRaisesRegex(ValueError, "invalid"),
            ):
                summarize(self.frame(("bad.csv", *values)))

    def test_file_checks(self):
        with self.assertRaisesRegex(ValueError, "distinct"):
            read_inputs(self.spark, [SAMPLE, SAMPLE])
        with TemporaryDirectory() as directory:
            path = Path(directory) / "sample.csv"
            path.write_text("Local Date, Local Time\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "headers"):
                read_inputs(self.spark, [path])
            path.write_text(",".join(REQUIRED) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "no data"):
                read_inputs(self.spark, [path])


if __name__ == "__main__":
    unittest.main()
