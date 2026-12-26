"""Experiment 02 reshapes readings into wide and hybrid tables: none of them may lose or invent a reading."""

import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pytest

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "benchmarks"))

import table_layout as tl  # noqa: E402
from unslake.config import load_config  # noqa: E402
from unslake.sim import VirtualFactory  # noqa: E402


@pytest.fixture(scope="module")
def layouts():
    cfg = load_config(ROOT / "config" / "factory.yaml")
    f = VirtualFactory(cfg, 1800)
    narrow = tl.narrow_table(pa.concat_tables(c.table for c in f.chunks()))
    con = duckdb.connect()
    con.register("narrow", narrow)
    metrics = tl.numeric_metrics(narrow)
    wide_plant, signals = tl.wide_plant_table(con, narrow)
    return {"narrow": narrow, "metrics": metrics, "signals": signals,
            "wide_machine": tl.wide_machine_table(con, narrow, metrics),
            "wide_plant": wide_plant, "hybrid": tl.hybrid_table(con, narrow)}


def test_wide_machine_keeps_every_reading(layouts):
    t = layouts["wide_machine"]
    cells = sum(t[m].length() - t[m].null_count for m in layouts["metrics"] + ["state"])
    assert cells == layouts["narrow"].num_rows


def test_wide_plant_keeps_every_reading(layouts):
    t = layouts["wide_plant"]
    cells = sum(t[c].length() - t[c].null_count for c in layouts["signals"])
    assert cells == layouts["narrow"].num_rows
    assert t.num_rows == len(pc.unique(layouts["narrow"]["event_ts"]))


def test_hybrid_keeps_every_reading(layouts):
    t = layouts["hybrid"]
    entries = duckdb.sql("SELECT sum(cardinality(metrics)) FROM t").fetchall()[0][0]
    states = t["state"].length() - t["state"].null_count
    assert entries + states == layouts["narrow"].num_rows


def test_typed_narrow_puts_counters_in_integer_column(layouts):
    t = tl.typed("narrow", layouts["narrow"])
    is_count = pc.equal(t["metric"], "count")
    assert pc.all(pc.equal(pc.is_valid(t["value_int"]), is_count)).as_py()
    assert pa.types.is_int64(t.schema.field("value_int").type)


def test_typed_hybrid_splits_counters(layouts):
    t = tl.typed("hybrid", layouts["hybrid"])
    keys = [k for (k,) in duckdb.sql("SELECT DISTINCT unnest(map_keys(metrics)) FROM t").fetchall()]
    assert "count" not in keys
    assert t.schema.field("counters").type.item_type == pa.int64()


def test_narrow_never_needs_rewrites(layouts):
    _, mixed = tl.late_rows(layouts["narrow"], ["line", "machine", "metric", "event_ts"])
    assert mixed == 0


def test_iceberg_roundtrip(tmp_path, layouts):
    pytest.importorskip("pyiceberg")
    cat = tl.catalog(tmp_path / "wh")
    t = tl.typed("wide_machine", layouts["wide_machine"])
    table = tl.write_iceberg(cat, "wide_machine", t, tmp_path / "data")
    assert table.scan().to_arrow().num_rows == t.num_rows
