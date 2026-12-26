# Daily traffic summaries with PySpark

Turn quarter-hour observations into one CSV row per **file and local date**. The [command-line example](traffic_daily.py) calculates total flow, mean speed, the busiest clock hour and its 15-minute peak hour factor. It runs locally on a small synthetic [fixture](examples/traffic.csv). The original [notebook](SparkSQL数据处理和分析.ipynb) and [data archive](data.rar) are preserved.

[中文说明](#中文说明) · [Input example](examples/traffic.csv) · [Tests](test_traffic_daily.py)

## Run a small example

Use Python 3.12 and a JDK 17 installation with `java` on your path. From the repository root in a POSIX shell, run the following commands. The script starts a local Spark session with two execution threads.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python traffic_daily.py examples/traffic.csv --out report.csv
python verify_report.py examples/traffic.csv --report report.csv
python -m unittest discover -v
```

The output path must be new. Open `report.csv` to see these two days.

| Day | Rows | Valid flow | Total flow | Speed count | Mean speed | Peak hour | Peak samples | Peak flow | PHF15 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2019-08-01 | 8 | 8 | 200 | 8 | 67.5 | 9 | 4 | 100 | 0.625 |
| 2019-08-02 | 4 | 3 | 15 | 2 | 45 | 0 | 3 | 15 | |

On the first day, 09:00 and 10:00 both have a flow of 100. The earlier hour wins the tie. Its four flows are 10, 20, 30 and 40, so `PHF15 = 100 / (4 × 40) = 0.625`. On the second day, one flow is missing, leaving only three valid quarters. The factor stays blank.

## Bring your own CSV files

Pass one or more UTF-8 CSV paths with distinct file names. Extra columns are allowed. Leading and trailing spaces around headers are ignored. Each input needs four columns.

| Header | Expected value |
|---|---|
| `Local Date` | Calendar date such as `2019/8/1` |
| `Local Time` | Local clock time such as `9:14:00` or `09:14:00` |
| `Total Carriageway Flow` | Nonnegative 32-bit integer or blank |
| `Speed Value` | Nonnegative decimal with up to six digits on either side of the decimal point, or blank |

After extracting `data.rar` into `data/` with a RAR-compatible tool, you can run the original data in one batch.

```sh
python traffic_daily.py data/*.csv --out archive-report.csv
python verify_report.py data/*.csv --report archive-report.csv
```

The [independent check](verify_report.py) reads the source files using the Python standard library and compares all nine numeric columns, including missing values. It assumes valid inputs and keeps one file and the daily summaries in memory. A local run with PySpark 3.5.10 read 40,992 records in 14 files and matched all 427 file-days. Some timestamps differ from the usual :14, :29, :44 and :59 marks. The script assigns each timestamp to its containing 15-minute interval and rejects duplicate slots within the same file and date.

## Reading the results

- The script sorts observations by time within each file and day. It carries the last known speed forward before excluding missing flow from both aggregates. Leading unknown speeds stay unknown. Speeds retain the source units.
- `rows` counts observations, `valid_flow` counts nonempty flows and `speed_count` counts speeds included in the arithmetic mean after filling. A day with no flow observations retains its row with blank total and peak values. Zero is a valid flow.
- The busiest clock hour uses observed flow. An incomplete hour can still rank first. Check `peak_samples` before comparing days. PHF15 is blank when the selected hour lacks four valid quarters or its maximum is zero.
- Decimal calculations round the mean to four places and PHF15 to six. Only the daily aggregates are collected for local CSV export. This example expects those aggregates to fit in driver memory.

The original notebook used Python 3.9.0, Spark 3.2.1, Hadoop 3.2.3 and JDK 1.8.0_111. The companion script keeps its own environment. It defines explicit tie, day-boundary and missing-data rules, accepts the dates in the input, and does not execute or rewrite the notebook. Its summaries are a separate analysis.

## 中文说明

这是一个可在本地运行的交通流量统计示例。准备 Python 3.12 和 JDK 17 后，按上方命令运行 12 行合成数据即可，无需先解压原始附件。结果中的 `source` 和 `day` 分别表示文件名与本地日期。相同日期的不同文件单独计算。

先在同一文件、同一天内按时间向前填充车速，再排除流量缺失的观测。当天开头缺失的车速不会从前一天借值。示例第一天两个小时流量相同，取更早的 9 时，15 分钟高峰小时系数是 0.625。第二天高峰小时只有三个有效观测，因此该系数留空。重复的 15 分钟时段会报错，已有的输出文件不会被覆盖。

可以用 `verify_report.py` 逐项核对结果。它只用 Python 标准库，按时间顺序重新计算。对原压缩包中的 14 份 CSV 验证时，427 组按文件和日期汇总的结果全部一致。

历史笔记本和数据压缩包保持原样。新脚本使用独立的依赖版本，并明确规定并列、跨日和缺测时的处理方式。
