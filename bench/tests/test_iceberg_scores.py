"""calm_bench.iceberg_scores against a real Iceberg table laid out like the Hadoop table Flink
writes (metadata/version-hint.text -> metadata/vN.metadata.json)."""
import shutil

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("pyiceberg")

from calm_bench import iceberg_scores as ice  # noqa: E402


def _rows(run, series, ts_list, score=0.0):
    return [{"run_id": run, "series_id": series, "ts": t, "actual": float(t), "q20": -2.0, "q30": -1.0,
             "q70": 1.0, "q80": 2.0, "score": score, "model_version": "base"} for t in ts_list]


@pytest.fixture
def table(tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType

    wh = tmp_path / "warehouse"
    wh.mkdir()
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/cat.db", warehouse=f"file://{wh}")
    cat.create_namespace("calm")
    schema = Schema(
        NestedField(1, "run_id", StringType(), required=True),
        NestedField(2, "series_id", StringType(), required=True),
        NestedField(3, "ts", LongType(), required=True),
        NestedField(4, "actual", DoubleType(), required=True),
        NestedField(6, "q20", DoubleType(), required=True),
        NestedField(7, "q30", DoubleType(), required=True),
        NestedField(8, "q70", DoubleType(), required=True),
        NestedField(9, "q80", DoubleType(), required=True),
        NestedField(12, "score", DoubleType(), required=True),
        NestedField(14, "model_version", StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="run_id"))
    t = cat.create_table("calm.scores", schema=schema, partition_spec=spec,
                         location=f"file://{wh}/calm/scores")
    arrow_schema = t.schema().as_arrow()

    def append(rows):
        t.append(pa.Table.from_pylist(rows, schema=arrow_schema))
        # mimic HadoopTableOperations: vN.metadata.json plus a version hint
        meta = wh / "calm" / "scores" / "metadata"
        n = len(list(meta.glob("v*.metadata.json"))) + 1
        shutil.copy(t.metadata_location.removeprefix("file://"), meta / f"v{n}.metadata.json")
        (meta / "version-hint.text").write_text(str(n), encoding="utf-8")

    return wh, append


def test_reads_only_the_requested_run(table):
    wh, append = table
    append(_rows("r1", "a", range(10)) + _rows("r1", "b", range(5)))
    append(_rows("r2", "a", range(3)))
    tdir = ice.table_dir(f"file://{wh}")
    assert ice.metadata_location(tdir).name == "v2.metadata.json"
    rows = ice.read_run(tdir, "r1")
    assert len(rows) == 15 and {r["run_id"] for r in rows} == {"r1"}
    summ = ice.snapshot_summary(tdir)
    assert summ["snapshots"] == 2 and summ["total_records"] == "18"


def test_collect_counts_duplicates(table):
    wh, append = table
    append(_rows("r1", "a", range(10)))
    append(_rows("r1", "a", range(8, 10), score=0.0))   # a repeated (series, ts), as a broken sink would write
    stats = {}
    got = ice.collect(ice.table_dir(wh), "r1", {"a": 10}, timeout_s=0, stats=stats)
    assert len(got["a"]) == 10
    assert stats["a"]["records"] == 12 and stats["a"]["duplicates"] == 2 and stats["a"]["dup_max_abs_diff"] == 0.0


def test_metadata_location_without_hint_uses_highest_version(tmp_path):
    meta = tmp_path / "t" / "metadata"
    meta.mkdir(parents=True)
    for v in (1, 2, 10):
        (meta / f"v{v}.metadata.json").write_text("{}", encoding="utf-8")
    assert ice.metadata_location(tmp_path / "t").name == "v10.metadata.json"


def test_table_dir_accepts_file_uris():
    assert str(ice.table_dir("file:///warehouse")) == "/warehouse/calm/scores"
    assert str(ice.table_dir("/warehouse")) == "/warehouse/calm/scores"
