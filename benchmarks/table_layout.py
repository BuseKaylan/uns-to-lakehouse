"""Experiment 02: narrow, wide or hybrid? Four table layouts for the same sensor data in Iceberg.

One simulated day of the virtual factory is stored as four Iceberg tables:

* narrow       one row per reading: (event_ts, site, area, line, machine, metric, unit, value, ...)
* wide_machine one row per machine and second, one column per metric (pressure, speed, ...)
* wide_plant   one row per second for the whole plant, one column per signal (historian style)
* hybrid       one row per machine and second, the metrics in a map<string, double>

Every layout gets the storage decisions from experiment 01 (sorted, zstd, delta-encoded
timestamps, delivery delay instead of a second timestamp). The data files are written with
pyarrow and registered in a local Iceberg catalog (SQLite + file system). For each layout the
script reports size, write time, four typical queries run with DuckDB over the table's data
files, and what late data and a new signal would do to it.

    python benchmarks/table_layout.py --duration 1d --repeats 5

Results land in benchmarks/results/02_table_layout/.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "benchmarks"))

from common import environment, markdown, save, timed  # noqa: E402
from unslake.cli import parse_duration  # noqa: E402
from unslake.config import load_config  # noqa: E402
from unslake.sim import VirtualFactory  # noqa: E402

ROW_GROUP = 1024 * 1024   # pyarrow's default; Iceberg's 128 MB row-group target holds a day of this plant
LAYOUTS = ["narrow", "wide_machine", "wide_plant", "hybrid"]
LABELS = {
    "narrow": "Narrow (one row per reading)",
    "wide_machine": "Wide per machine (column per metric)",
    "wide_plant": "Wide per plant (column per signal)",
    "hybrid": "Hybrid (row per machine, map of metrics)",
}


# ------------------------------------------------------------------ building the layouts

def to_arrow(result) -> pa.Table:
    """DuckDB 1.x calls it fetch_arrow_table, 2.x to_arrow_table."""
    fn = getattr(result, "to_arrow_table", None) or getattr(result, "fetch_arrow_table")
    return fn()


def narrow_table(readings: pa.Table) -> pa.Table:
    delay = pc.subtract(readings["delivered_ts"], readings["event_ts"]).cast(pa.int32())
    t = readings.drop_columns(["delivered_ts"]).append_column("delay_ms", delay)
    t = t.select(["event_ts", "site", "area", "line", "machine", "metric", "unit",
                  "value", "value_str", "delay_ms", "historical"])
    return t.sort_by([("area", "ascending"), ("line", "ascending"), ("machine", "ascending"),
                      ("metric", "ascending"), ("event_ts", "ascending")])


def numeric_metrics(narrow: pa.Table) -> list[str]:
    m = narrow.filter(pc.is_valid(narrow["value"]))["metric"]
    return sorted(pc.unique(m).to_pylist())


def wide_machine_table(con, narrow: pa.Table, metrics: list[str]) -> pa.Table:
    cols = ",\n".join(f"max(value) FILTER (WHERE metric = '{m}') AS \"{m}\"" for m in metrics)
    return to_arrow(con.sql(f"""
        SELECT event_ts, any_value(site) AS site, area, line, machine,
               {cols},
               max(value_str) FILTER (WHERE metric = 'state') AS state,
               max(delay_ms)::INTEGER AS delay_ms, bool_or(historical) AS historical
        FROM narrow GROUP BY event_ts, area, line, machine
        ORDER BY area, line, machine, event_ts"""))


def signal_column(line: str, machine: str, metric: str) -> str:
    return f"{line}__{machine}__{metric}".replace("-", "_")


def wide_plant_table(con, narrow: pa.Table) -> tuple[pa.Table, list[str]]:
    sig = con.execute("SELECT DISTINCT line, machine, metric FROM narrow ORDER BY 1, 2, 3").fetchall()
    cols = []
    for line, machine, metric in sig:
        name = signal_column(line, machine, metric)
        src = "value_str" if metric == "state" else "value"
        cols.append(f"max({src}) FILTER (WHERE line = '{line}' AND machine = '{machine}' "
                    f"AND metric = '{metric}') AS \"{name}\"")
    t = to_arrow(con.sql(f"SELECT event_ts, {', '.join(cols)} FROM narrow GROUP BY event_ts ORDER BY event_ts"))
    return t, [signal_column(*s) for s in sig]


def hybrid_table(con, narrow: pa.Table) -> pa.Table:
    return to_arrow(con.sql("""
        SELECT event_ts, any_value(site) AS site, area, line, machine,
               map_from_entries(list({'key': metric, 'value': value})
                                FILTER (WHERE value IS NOT NULL AND metric <> 'state')) AS metrics,
               max(value_str) FILTER (WHERE metric = 'state') AS state,
               max(delay_ms)::INTEGER AS delay_ms, bool_or(historical) AS historical
        FROM narrow GROUP BY event_ts, area, line, machine
        ORDER BY area, line, machine, event_ts"""))


def typed(key: str, t: pa.Table) -> pa.Table:
    """Give counters their real type. Sparkplug announces a datatype for every metric in DBIRTH
    (the count is an unsigned integer), so a connector knows it without guessing."""
    if key == "narrow":
        is_count = pc.equal(t["metric"], "count")
        as_int = pc.if_else(is_count, pc.cast(t["value"], pa.int64(), safe=False), pa.scalar(None, pa.int64()))
        as_float = pc.if_else(is_count, pa.scalar(None, pa.float64()), t["value"])
        i = t.column_names.index("value")
        return t.set_column(i, "value", as_float).add_column(i + 1, "value_int", as_int)
    if key == "hybrid":
        con = duckdb.connect()
        con.register("h", t)
        return to_arrow(con.sql("""
            SELECT event_ts, site, area, line, machine,
                   map_from_entries(list_filter(map_entries(metrics), lambda e: e.key <> 'count')) AS metrics,
                   CASE WHEN metrics['count'] IS NULL THEN NULL
                        ELSE MAP {'count': metrics['count']::BIGINT} END AS counters,
                   state, delay_ms, historical
            FROM h"""))
    for i, name in enumerate(t.column_names):
        if name == "count" or name.endswith("__count"):
            t = t.set_column(i, name, pc.cast(t[name], pa.int64()))
    return t


# ------------------------------------------------------------------ writing

def write_parquet(t: pa.Table, path: Path) -> None:
    """The experiment 01 recipe: zstd, delta encoding for integer columns, dictionary for the rest."""
    delta = {f.name: "DELTA_BINARY_PACKED" for f in t.schema if pa.types.is_integer(f.type)}
    dict_cols = [c for c in t.column_names if c not in delta]
    pq.write_table(t, path, compression="zstd", row_group_size=ROW_GROUP,
                   use_dictionary=dict_cols, column_encoding=delta)


def catalog(warehouse: Path):
    from pyiceberg.catalog.sql import SqlCatalog
    warehouse.mkdir(parents=True, exist_ok=True)
    cat = SqlCatalog("bench", uri=f"sqlite:///{warehouse}/catalog.db", warehouse=f"file://{warehouse}")
    cat.create_namespace_if_not_exists("plant")
    return cat


def write_iceberg(cat, name: str, t: pa.Table, data_dir: Path):
    """Write one Parquet file with our own settings and register it in a new Iceberg table."""
    ident = f"plant.{name}"
    if cat.table_exists(ident):
        old = Path(cat.load_table(ident).location().removeprefix("file://"))
        cat.drop_table(ident)
        shutil.rmtree(old, ignore_errors=True)
    table = cat.create_table(ident, schema=t.schema)
    data_dir.mkdir(parents=True, exist_ok=True)
    path = data_dir / f"{name}-{time.time_ns()}.parquet"
    write_parquet(t, path)
    table.add_files([str(path)])
    return table


def data_files(table) -> list[str]:
    table.refresh()
    return [task.file.file_path.removeprefix("file://") for task in table.scan().plan_files()]


def metadata_bytes(table) -> int:
    """Bytes of Iceberg metadata (table metadata JSON, manifest lists and manifests)."""
    loc = Path(table.metadata_location.removeprefix("file://")).parent
    return sum(p.stat().st_size for p in loc.iterdir() if p.is_file())


def footer_bytes(path: str) -> int:
    return pq.ParquetFile(path).metadata.serialized_size


# ------------------------------------------------------------------ queries

def queries(start_ms: int) -> dict[str, dict[str, str]]:
    """The same four questions in each layout's SQL. {files} is replaced by the table's data files."""
    h14, h15, noon = start_ms + 8 * 3600_000, start_ms + 9 * 3600_000, start_ms + 6 * 3600_000
    p, s = signal_column("line-1", "filler", "pressure"), signal_column("line-1", "filler", "speed")
    return {
        "Q1 one sensor, one hour": {
            "narrow": f"""SELECT event_ts, value FROM {{files}}
                WHERE line = 'line-2' AND machine = 'filler' AND metric = 'pressure'
                  AND event_ts >= {h14} AND event_ts < {h15} ORDER BY event_ts""",
            "wide_machine": f"""SELECT event_ts, pressure FROM {{files}}
                WHERE line = 'line-2' AND machine = 'filler' AND pressure IS NOT NULL
                  AND event_ts >= {h14} AND event_ts < {h15} ORDER BY event_ts""",
            "wide_plant": f"""SELECT event_ts, line_2__filler__pressure FROM {{files}}
                WHERE line_2__filler__pressure IS NOT NULL
                  AND event_ts >= {h14} AND event_ts < {h15} ORDER BY event_ts""",
            "hybrid": f"""SELECT event_ts, metrics['pressure'] AS pressure FROM {{files}}
                WHERE line = 'line-2' AND machine = 'filler' AND metrics['pressure'] IS NOT NULL
                  AND event_ts >= {h14} AND event_ts < {h15} ORDER BY event_ts""",
        },
        "Q2 one metric, every machine, hourly": {
            "narrow": """SELECT line, machine, event_ts // 3600000 AS hour, avg(value) FROM {files}
                WHERE metric = 'vibration' GROUP BY ALL ORDER BY ALL""",
            "wide_machine": """SELECT line, machine, event_ts // 3600000 AS hour, avg(vibration) FROM {files}
                WHERE vibration IS NOT NULL GROUP BY ALL ORDER BY ALL""",
            "wide_plant": "WIDE_PLANT_Q2",
            "hybrid": """SELECT line, machine, event_ts // 3600000 AS hour, avg(metrics['vibration']) FROM {files}
                WHERE metrics['vibration'] IS NOT NULL GROUP BY ALL ORDER BY ALL""",
        },
        "Q3 machine snapshot at noon": {
            "narrow": f"""SELECT metric, arg_max(coalesce(value::VARCHAR, value_int::VARCHAR, value_str), event_ts) FROM {{files}}
                WHERE line = 'line-1' AND machine = 'capper' AND event_ts <= {noon}
                GROUP BY metric ORDER BY metric""",
            "wide_machine": "WIDE_MACHINE_Q3",
            "wide_plant": "WIDE_PLANT_Q3",
            "hybrid": "HYBRID_Q3",
        },
        "Q4 two signals side by side, per minute": {
            "narrow": """SELECT event_ts // 60000 AS minute,
                       avg(value) FILTER (WHERE metric = 'pressure') AS pressure,
                       avg(value) FILTER (WHERE metric = 'speed') AS speed
                FROM {files} WHERE line = 'line-1' AND machine = 'filler'
                  AND metric IN ('pressure', 'speed') GROUP BY ALL ORDER BY ALL""",
            "wide_machine": """SELECT event_ts // 60000 AS minute, avg(pressure), avg(speed) FROM {files}
                WHERE line = 'line-1' AND machine = 'filler' GROUP BY ALL ORDER BY ALL""",
            "wide_plant": f"""SELECT event_ts // 60000 AS minute, avg({p}), avg({s}) FROM {{files}}
                GROUP BY ALL ORDER BY ALL""",
            "hybrid": """SELECT event_ts // 60000 AS minute, avg(metrics['pressure']), avg(metrics['speed'])
                FROM {files} WHERE line = 'line-1' AND machine = 'filler' GROUP BY ALL ORDER BY ALL""",
        },
    }


def generated_queries(q, signals: list[str], metrics: list[str], start_ms: int) -> None:
    """Queries whose SQL depends on the columns that exist: fill them in."""
    noon = start_ms + 6 * 3600_000
    vib = [c for c in signals if c.endswith("__vibration")]
    q["Q2 one metric, every machine, hourly"]["wide_plant"] = (
        "SELECT event_ts // 3600000 AS hour, "
        + ", ".join(f"avg({c})" for c in vib) + " FROM {files} GROUP BY ALL ORDER BY ALL")
    cap = [c for c in signals if c.startswith("line_1__capper__")]
    q["Q3 machine snapshot at noon"]["wide_plant"] = (
        "SELECT " + ", ".join(f"arg_max({c}, event_ts) FILTER (WHERE {c} IS NOT NULL) AS {c.split('__')[-1]}"
                              for c in cap)
        + f" FROM {{files}} WHERE event_ts <= {noon}")
    m_cols = metrics + ["state"]
    q["Q3 machine snapshot at noon"]["wide_machine"] = (
        "SELECT " + ", ".join(f'arg_max("{m}", event_ts) FILTER (WHERE "{m}" IS NOT NULL) AS "{m}"' for m in m_cols)
        + f" FROM {{files}} WHERE line = 'line-1' AND machine = 'capper' AND event_ts <= {noon}")
    q["Q3 machine snapshot at noon"]["hybrid"] = (
        "SELECT " + ", ".join(f"arg_max(metrics['{m}'], event_ts) FILTER (WHERE metrics['{m}'] IS NOT NULL) AS {m}"
                              for m in metrics if m != "count")
        + ", arg_max(counters['count'], event_ts) FILTER (WHERE counters['count'] IS NOT NULL) AS count"
        + ", arg_max(state, event_ts) FILTER (WHERE state IS NOT NULL) AS state"
        + f" FROM {{files}} WHERE line = 'line-1' AND machine = 'capper' AND event_ts <= {noon}")


def run_query(con, sql: str, files: list[str], repeats: int) -> tuple[float, int]:
    src = "read_parquet([" + ", ".join(f"'{f}'" for f in files) + "])"
    sql = sql.replace("{files}", src)
    con.execute(sql).fetchall()  # warm up
    seconds, rows = timed(lambda: con.execute(sql).fetchall(), repeats)
    return seconds, len(rows)


# ------------------------------------------------------------------ late data and new signals

def late_rows(narrow: pa.Table, keys: list[str]) -> tuple[int, int]:
    """How many rows of a layout contain at least one reading that arrived late.

    A row whose readings all arrive late is simply written late: an append. A row that mixes
    live and late readings was already written when the late ones arrive, so it has to be
    rewritten (an upsert). Returns (rows with late readings, rows that mix live and late)."""
    con = duckdb.connect()
    con.register("n", narrow)
    k = ", ".join(keys)
    late, mixed = con.execute(f"""
        SELECT count(*) FILTER (WHERE any_late), count(*) FILTER (WHERE any_late AND any_live)
        FROM (SELECT bool_or(historical) AS any_late, bool_or(NOT historical) AS any_live
              FROM n GROUP BY {k})""").fetchone()
    return late, mixed


def new_signal(cat, tables: dict, narrow: pa.Table) -> list[dict]:
    """Add one sensor (humidity on line-3/palletizer) to every layout and see what has to change."""
    from pyiceberg.types import DoubleType
    out = []
    t0 = int(pc.max(narrow["event_ts"]).as_py()) + 1000
    n = 60
    ts = pa.array([t0 + i * 1000 for i in range(n)], pa.int64())
    vals = pa.array([45.0 + (i % 7) * 0.1 for i in range(n)], pa.float64())
    for name, table in tables.items():
        before = len(table.schema().fields)
        files_before = set(data_files(table))
        t = time.perf_counter()
        common = {"event_ts": ts, "site": pa.array(["acme-plant"] * n), "area": pa.array(["packaging-area"] * n),
                  "line": pa.array(["line-3"] * n), "machine": pa.array(["palletizer"] * n),
                  "delay_ms": pa.array([0] * n, pa.int32()), "historical": pa.array([False] * n)}
        if name in ("wide_machine", "wide_plant"):
            col = "humidity" if name == "wide_machine" else signal_column("line-3", "palletizer", "humidity")
            with table.update_schema() as upd:
                upd.add_column(col, DoubleType())
            table.refresh()
        schema = table.schema().as_arrow()
        cols = {f.name: pa.nulls(n, f.type) for f in schema}
        if name == "narrow":
            cols.update(common, metric=pa.array(["humidity"] * n), unit=pa.array(["%RH"] * n), value=vals)
        elif name == "hybrid":
            cols.update(common, metrics=pa.array([[("humidity", v)] for v in vals.to_pylist()],
                                                 pa.map_(pa.string(), pa.float64())))
        elif name == "wide_machine":
            cols.update(common, humidity=vals)
        else:
            cols.update(event_ts=ts, **{col: vals})
        rows = pa.table({f.name: cols[f.name] for f in schema})
        rows = rows.cast(table.schema().as_arrow())
        table.append(rows)
        seconds = time.perf_counter() - t
        table.refresh()
        after = len(table.schema().fields)
        rewritten = len(files_before - set(data_files(table)))
        out.append({"layout": LABELS[name], "schema_change": "yes" if after > before else "no",
                    "columns_before": before, "columns_after": after,
                    "data_files_rewritten": rewritten, "seconds": round(seconds, 3)})
    return out


# ------------------------------------------------------------------ scale check

def scaled(cfg, factor: int):
    """The same plant with every line copied `factor` times (line-1, line-1-x2, ...)."""
    import dataclasses
    machines = [dataclasses.replace(m, line=m.line if k == 0 else f"{m.line}-x{k + 1}")
                for k in range(factor) for m in cfg.machines]
    return dataclasses.replace(cfg, machines=machines)


def scale_check(cfg, factors: list[int], duration: int, tmp: Path, repeats: int) -> list[dict]:
    """How narrow and wide layouts behave as the plant grows: one hour of 1x, 10x and 20x the plant."""
    out = []
    for f in factors:
        c = scaled(cfg, f)
        factory = VirtualFactory(c, duration)
        narrow = narrow_table(pa.concat_tables(ch.table for ch in factory.chunks()))
        con = duckdb.connect()
        con.register("narrow", narrow)
        metrics = numeric_metrics(narrow)
        layouts = {"narrow": narrow, "wide_machine": wide_machine_table(con, narrow, metrics),
                   "wide_plant": wide_plant_table(con, narrow)[0]}
        cat = catalog(tmp / f"scale-{f}")
        for key, plain in layouts.items():
            t = typed(key, plain)
            sec, table = timed(lambda: write_iceberg(cat, key, t, tmp / f"scale-{f}-data" / key), repeats)
            files = data_files(table)
            q = {"narrow": "SELECT avg(value) FROM {files} WHERE line = 'line-2' AND machine = 'filler' "
                           "AND metric = 'pressure'",
                 "wide_machine": "SELECT avg(pressure) FROM {files} WHERE line = 'line-2' AND machine = 'filler'",
                 "wide_plant": "SELECT avg(line_2__filler__pressure) FROM {files}"}[key]
            q_s, _ = run_query(duckdb.connect(), q, files, 15)
            out.append({"plant_size": f"{f}x", "signals": len(factory.sensors), "layout": LABELS[key],
                        "columns": t.num_columns, "rows": t.num_rows,
                        "data_mb": round(sum(Path(x).stat().st_size for x in files) / 1e6, 2),
                        "parquet_footer_kb": round(sum(footer_bytes(x) for x in files) / 1e3, 1),
                        "iceberg_metadata_kb": round(metadata_bytes(table) / 1e3, 1),
                        "write_seconds": round(sec, 2), "one_sensor_avg_ms": round(q_s * 1000, 2)})
            print(f"  {f:>3}x  {len(factory.sensors):>5} signals  {LABELS[key]:<40} {t.num_columns:>5} cols "
                  f"footer {out[-1]['parquet_footer_kb']:>8} KB  metadata {out[-1]['iceberg_metadata_kb']:>8} KB  "
                  f"query {out[-1]['one_sensor_avg_ms']:>7} ms", file=sys.stderr)
    return out


# ------------------------------------------------------------------ charts

def charts(sizes, qres, out_dir: Path, scale=None) -> list[Path]:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed, skipping charts", file=sys.stderr)
        return []
    bg, fg, muted, grid = "#0E1525", "#F4F2EC", "#B4B2A9", "#26314B"
    col = {"narrow": "#7F77DD", "wide_machine": "#5DCAA5", "wide_plant": "#F0C46A", "hybrid": "#F0997B"}
    plt.rcParams.update({"font.family": ["Inter", "DejaVu Sans"], "font.size": 12, "text.color": fg,
                         "axes.labelcolor": muted, "xtick.color": muted, "ytick.color": fg})
    paths = []

    def style(ax):
        for s_ in ax.spines.values():
            s_.set_visible(False)
        ax.xaxis.grid(True, color=grid); ax.set_axisbelow(True); ax.tick_params(length=0)

    # 1. size: every value as a double (grey) and with real types (colour)
    fig, ax = plt.subplots(figsize=(12, 5.2), facecolor=bg); ax.set_facecolor(bg)
    ys = list(range(len(sizes)))
    ax.barh([y - 0.19 for y in ys], [s_["all_double_mb"] for s_ in sizes], height=0.36, color="#4A5675",
            label="every value stored as a double")
    ax.barh([y + 0.19 for y in ys], [s_["data_mb"] for s_ in sizes], height=0.36,
            color=[col[s_["key"]] for s_ in sizes], label="counters as integers (typed)")
    top = max(s_["all_double_mb"] for s_ in sizes)
    for y, s_ in zip(ys, sizes):
        ax.text(s_["all_double_mb"] + top * 0.01, y - 0.19, f"{s_['all_double_mb']:.2f} MB", va="center",
                color=muted, fontsize=10.5)
        ax.text(s_["data_mb"] + top * 0.01, y + 0.19, f"{s_['data_mb']:.2f} MB  ·  {s_['rows']:,} rows",
                va="center", color=fg, fontsize=10.5)
    ax.set_yticks(ys); ax.set_yticklabels([LABELS[s_["key"]] for s_ in sizes]); ax.invert_yaxis()
    ax.set_xlim(0, top * 1.4)
    ax.set_xlabel("MB per day (Iceberg data files)")
    ax.set_title("Same day, four table layouts", color=fg, loc="left", fontsize=16, pad=14, fontweight="bold")
    leg = ax.legend(frameon=False, loc="upper right", fontsize=10.5)
    for txt in leg.get_texts():
        txt.set_color(muted)
    style(ax); fig.tight_layout()
    p = out_dir / "size_by_layout.png"; fig.savefig(p, dpi=150, facecolor=bg); plt.close(fig); paths.append(p)

    # 2. query times, grouped
    qs = list(dict.fromkeys(r["query"] for r in qres))
    fig, ax = plt.subplots(figsize=(12, 6.2), facecolor=bg); ax.set_facecolor(bg)
    h = 0.19
    for i, key in enumerate(LAYOUTS):
        ys = [j + (i - 1.5) * h for j in range(len(qs))]
        ms = [next(r["ms"] for r in qres if r["query"] == q and r["key"] == key) for q in qs]
        ax.barh(ys, ms, height=h * 0.92, color=col[key], label=LABELS[key])
        for y, v in zip(ys, ms):
            ax.text(v + 0.3, y, f"{v:.1f}", va="center", color=muted, fontsize=9.5)
    ax.set_yticks(range(len(qs))); ax.set_yticklabels(qs); ax.invert_yaxis()
    ax.set_xlabel("Query time in ms (DuckDB, median)")
    ax.set_title("Four questions, four layouts", color=fg, loc="left", fontsize=16, pad=14, fontweight="bold")
    leg = ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.42, -0.3), ncol=2, fontsize=11)
    for txt in leg.get_texts():
        txt.set_color(muted)
    style(ax); fig.tight_layout()
    p = out_dir / "query_times.png"; fig.savefig(p, dpi=150, facecolor=bg); plt.close(fig); paths.append(p)

    # 3. scale check: what a file has to carry about its columns as the plant grows
    if scale:
        fig, axes = plt.subplots(1, 2, figsize=(12, 4.8), facecolor=bg)
        for ax, field, title in ((axes[0], "parquet_footer_kb", "Parquet footer per file (KB)"),
                                 (axes[1], "data_mb", "Data per hour (MB)")):
            ax.set_facecolor(bg)
            for key in ("narrow", "wide_machine", "wide_plant"):
                rows = [r for r in scale if r["layout"] == LABELS[key]]
                xs = [r["signals"] for r in rows]
                ys = [r[field] for r in rows]
                ax.plot(xs, ys, color=col[key], marker="o", lw=2.5, label=LABELS[key])
                if field == "data_mb" or key == "wide_plant":
                    ax.text(xs[-1], ys[-1], f"  {ys[-1]:g}", color=col[key], va="center", fontsize=10.5)
            if field == "parquet_footer_kb":
                flat = [r[field] for r in scale if r["layout"] != LABELS["wide_plant"]]
                ax.text(xs[-1], max(flat), f"  {min(flat):g}–{max(flat):g}", color=muted, va="bottom", fontsize=10.5)
            ax.set_title(title, color=fg, loc="left", fontsize=13, pad=10, fontweight="bold")
            ax.set_xlabel("Signals in the plant")
            ax.set_xticks([r["signals"] for r in scale if r["layout"] == LABELS["narrow"]])
            ax.yaxis.grid(True, color=grid); ax.set_axisbelow(True); ax.tick_params(length=0, colors=muted)
            for s_ in ax.spines.values():
                s_.set_visible(False)
        leg = axes[0].legend(frameon=False, fontsize=10, loc="upper left")
        for txt in leg.get_texts():
            txt.set_color(muted)
        fig.suptitle("As the plant grows", color=fg, x=0.01, ha="left", fontsize=16, fontweight="bold")
        fig.tight_layout()
        p = out_dir / "scale_check.png"; fig.savefig(p, dpi=150, facecolor=bg); plt.close(fig); paths.append(p)
    return paths


# ------------------------------------------------------------------ main

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=str(ROOT / "config" / "factory.yaml"))
    ap.add_argument("--duration", type=parse_duration, default=parse_duration("1d"))
    ap.add_argument("--repeats", type=int, default=5, help="repeats for writes")
    ap.add_argument("--query-repeats", type=int, default=25, help="repeats for each query")
    ap.add_argument("--scale", default="1,10,20",
                    help="plant sizes for the scale check, as multiples of the factory's lines ('' to skip)")
    ap.add_argument("--out", default=str(ROOT / "benchmarks" / "results" / "02_table_layout"))
    args = ap.parse_args()
    out_dir = Path(args.out)

    cfg = load_config(args.config)
    print(f"simulating {args.duration}s ...", file=sys.stderr)
    factory = VirtualFactory(cfg, args.duration)
    readings = pa.concat_tables(c.table for c in factory.chunks())
    narrow = narrow_table(readings)
    metrics = numeric_metrics(narrow)

    con = duckdb.connect()
    con.register("narrow", narrow)
    print("building layouts ...", file=sys.stderr)
    build = {}
    build["narrow"] = narrow
    t = time.perf_counter(); build["wide_machine"] = wide_machine_table(con, narrow, metrics)
    t_wm = time.perf_counter() - t
    t = time.perf_counter(); build["wide_plant"], signals = wide_plant_table(con, narrow)
    t_wp = time.perf_counter() - t
    t = time.perf_counter(); build["hybrid"] = hybrid_table(con, narrow)
    t_hy = time.perf_counter() - t
    reshape = {"narrow": 0.0, "wide_machine": t_wm, "wide_plant": t_wp, "hybrid": t_hy}

    tmp = Path(tempfile.mkdtemp(prefix="unslake-02-"))
    try:
        cat = catalog(tmp / "warehouse")
        tables, sizes = {}, []
        for key in LAYOUTS:
            plain = build[key]
            untyped_path = tmp / f"{key}-all-double.parquet"
            write_parquet(plain, untyped_path)
            t_ = typed(key, plain)
            sec, tables[key] = timed(lambda: write_iceberg(cat, key, t_, tmp / "data" / key), args.repeats)
            files = data_files(tables[key])
            data = sum(Path(f).stat().st_size for f in files)
            cells = plain.num_rows * (plain.num_columns - 1)
            nulls = sum(c.null_count for c in plain.columns[1:])
            sizes.append({
                "key": key, "layout": LABELS[key], "rows": t_.num_rows, "columns": t_.num_columns,
                "all_double_mb": round(untyped_path.stat().st_size / 1e6, 2),
                "data_mb": round(data / 1e6, 2), "bytes_per_reading": round(data / narrow.num_rows, 2),
                "null_cells_pct": round(100 * nulls / cells, 1),
                "parquet_footer_kb": round(sum(footer_bytes(f) for f in files) / 1e3, 1),
                "iceberg_metadata_kb": round(metadata_bytes(tables[key]) / 1e3, 1),
                "reshape_seconds": round(reshape[key], 2), "write_seconds": round(sec, 2),
            })
            print(f"  {LABELS[key]:<44} {t_.num_rows:>10,} rows {t_.num_columns:>3} cols "
                  f"{untyped_path.stat().st_size / 1e6:6.2f} -> {data / 1e6:5.2f} MB  {100 * nulls / cells:5.1f}% null", file=sys.stderr)

        # queries
        print("running queries ...", file=sys.stderr)
        q = queries(cfg.start_ms)
        generated_queries(q, signals, metrics, cfg.start_ms)
        qcon = duckdb.connect()
        qres = []
        for qname, per_layout in q.items():
            for key in LAYOUTS:
                s_, n_ = run_query(qcon, per_layout[key], data_files(tables[key]), args.query_repeats)
                qres.append({"query": qname, "key": key, "layout": LABELS[key],
                             "ms": round(s_ * 1000, 2), "result_rows": n_,
                             "sql_chars": len(" ".join(per_layout[key].split()))})
                print(f"  {qname:<42} {LABELS[key]:<44} {s_ * 1000:7.2f} ms", file=sys.stderr)

        # late data
        print("late data and a new signal ...", file=sys.stderr)
        keys = {"narrow": ["line", "machine", "metric", "event_ts"],
                "wide_machine": ["line", "machine", "event_ts"],
                "wide_plant": ["event_ts"],
                "hybrid": ["line", "machine", "event_ts"]}
        late = []
        for key in LAYOUTS:
            rows_late, mixed = late_rows(narrow, keys[key])
            late.append({"layout": LABELS[key], "rows": build[key].num_rows, "rows_with_late_data": rows_late,
                         "rows_to_rewrite": mixed, "rows_to_rewrite_pct": round(100 * mixed / build[key].num_rows, 2)})

        evolution = new_signal(cat, tables, narrow)

        scale = []
        factors = [int(x) for x in args.scale.split(",") if x.strip()]
        if factors:
            print("scale check (one hour per plant size) ...", file=sys.stderr)
            scale = scale_check(cfg, factors, 3600, tmp, args.repeats)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    try:
        import pyiceberg
        pyiceberg_version = pyiceberg.__version__
    except ImportError:
        pyiceberg_version = None
    env = environment()
    env["pyiceberg"] = pyiceberg_version
    meta = {"experiment": "02_table_layout", "duration_s": args.duration, "seed": cfg.seed,
            "machines": len(cfg.machines), "signals": len(factory.sensors),
            "published_readings": narrow.num_rows, "row_group_rows": ROW_GROUP,
            "repeats": args.repeats, "query_repeats": args.query_repeats, "environment": env}
    for s_ in sizes:
        s_.pop("key")
    save(sizes, "size_by_layout", meta, out_dir)
    save([{k: v for k, v in r.items() if k != "key"} for r in qres], "query_times", meta, out_dir)
    save(late, "late_data", meta, out_dir)
    save(evolution, "new_signal", meta, out_dir)
    if scale:
        save(scale, "scale_check", meta, out_dir)
    for s_, key in zip(sizes, LAYOUTS):
        s_["key"] = key
    pngs = charts(sizes, qres, out_dir, scale)

    print(f"\n{meta['machines']} machines, {meta['signals']} signals, "
          f"{narrow.num_rows:,} readings in {args.duration}s\n")
    print(markdown(sizes, [("layout", "Layout"), ("rows", "Rows"), ("columns", "Columns"),
                           ("all_double_mb", "All double (MB)"), ("data_mb", "Typed (MB)"), ("bytes_per_reading", "B / reading"),
                           ("null_cells_pct", "Null cells %"), ("write_seconds", "Write (s)")]))
    print("\nQuery times (ms, median):")
    qs = list(dict.fromkeys(r["query"] for r in qres))
    rows = [{"query": qn, **{k: next(r["ms"] for r in qres if r["query"] == qn and r["key"] == k)
                             for k in LAYOUTS}} for qn in qs]
    print(markdown(rows, [("query", "Query")] + [(k, k) for k in LAYOUTS]))
    print("\nLate data:")
    print(markdown(late, [("layout", "Layout"), ("rows_with_late_data", "Rows with late data"),
                          ("rows_to_rewrite", "Rows to rewrite"), ("rows_to_rewrite_pct", "%")]))
    print("\nA new signal:")
    print(markdown(evolution, [("layout", "Layout"), ("schema_change", "Schema change"),
                               ("columns_before", "Columns before"), ("columns_after", "Columns after"),
                               ("data_files_rewritten", "Files rewritten")]))
    if scale:
        print("\nScale check (one hour):")
        print(markdown(scale, [("plant_size", "Plant"), ("signals", "Signals"), ("layout", "Layout"),
                               ("columns", "Columns"), ("data_mb", "Data (MB)"),
                               ("parquet_footer_kb", "Footer (KB)"), ("iceberg_metadata_kb", "Iceberg metadata (KB)"),
                               ("write_seconds", "Write (s)"), ("one_sensor_avg_ms", "Query (ms)")]))
    print(f"\nresults: {out_dir}" + (f"  charts: {', '.join(p.name for p in pngs)}" if pngs else ""))


if __name__ == "__main__":
    main()
