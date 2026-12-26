# Experiments

Every experiment runs on data from the same virtual factory (`config/factory.yaml`, seed 42),
writes its raw results to `benchmarks/results/<experiment>/` as CSV, JSON and PNG charts, and
records the environment it ran on. Timings are the median of several runs.

Results are committed to the repository, so every number in the blog series links back to
the exact run that produced it.

| # | Question | Script | Blog post | Status |
|---|---|---|---|---|
| 01 | How much space does sensor data really take? | `storage_footprint.py` | Part 3 | done |
| 02 | Narrow vs. wide vs. hybrid tables in Iceberg | `table_layout.py` | Part 4 | done |
| 03 | Partitioning and sort order | | Part 5 | planned |
| 04 | Commit interval and the small files problem | | Part 6 | planned |
| 05 | Throughput limits of a Python ingestion pipeline | | Part 7 | planned |
| 06 | Ignoring Sparkplug state: how wrong does uptime get? | | Part 8 | planned |

## 01 Storage footprint

```bash
make bench-storage
# or with options
.venv/bin/python benchmarks/storage_footprint.py --duration 7d --repeats 5
```

Writes one simulated day in eleven formats (JSON lines, CSV, Parquet with different compression,
sort orders and encodings) and answers three questions:

| Output | Question |
|---|---|
| `storage_footprint.csv`, `bytes_per_reading.png` | How big is each format, per reading and per year? |
| `bytes_by_column.csv`, `bytes_by_column.png` | Which columns take the space in each Parquet variant? |
| `report_by_exception.csv`, `report_by_exception.png` | How much does report-by-exception save, compared with storing every sample? |

Takes about two minutes on a laptop. Add `--skip-rbe` to skip the every-sample comparison.

## 02 Table layout

```bash
make bench-layout
# or with options
.venv/bin/python benchmarks/table_layout.py --duration 1d --query-repeats 50 --scale 1,10,20
```

Stores the same simulated day as four Iceberg tables (local SQLite catalog, no services needed)
and compares them:

| Layout | One row per | Values in |
|---|---|---|
| narrow | reading | `value`, `value_int`, `value_str` |
| wide_machine | machine and second | one column per metric |
| wide_plant | second | one column per signal (historian style) |
| hybrid | machine and second | a `map<string, double>` (plus a map for counters) |

| Output | Question |
|---|---|
| `size_by_layout.csv`, `size_by_layout.png` | How big is each layout, with every value as a double and with real types? |
| `query_times.csv`, `query_times.png` | How fast are four typical questions in DuckDB? |
| `late_data.csv` | Which rows would late (store-and-forward) data force us to rewrite? |
| `new_signal.csv` | What has to change when a sensor is added? |
| `scale_check.csv`, `scale_check.png` | What happens to narrow and wide tables as the plant grows to 10× and 20×? |

Takes about half a minute. The scale check needs a few GB of memory; `--scale ""` skips it.

## Ground rules

- Same config and seed for every experiment unless the experiment is about changing them.
- Report the hardware and library versions (captured automatically in the JSON output).
- At least three runs per measurement; report the median.
- Publish the raw results next to the blog post, including the inconvenient ones.
- Write down the limitations: this is simulated data on one machine, not a real plant.
