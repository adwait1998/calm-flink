import json

import numpy as np
import pytest

from calm_bench import datasets as D
from calm_bench import paper
from conftest import write_out


@pytest.mark.parametrize("fname,expected", [
    ("101-freeway-traffic.test.out", "101-freeway-traffic"),
    ("stock0.25_5.out", "stock0.25_5"),
    ("9.374_col_3.csv", "9.374_col_3"),
    ("KPI-e0747cad.txt", "KPI-e0747cad"),
    ("WSD_94.OUT", "WSD_94"),
])
def test_series_name(fname, expected):
    assert D.series_name(fname) == expected


def test_anomaly_groups():
    assert D.anomaly_groups([0, 1, 1, 0, 1, 0, 0, 1]) == 3
    assert D.anomaly_groups([1, 1]) == 1
    assert D.anomaly_groups([0, 0]) == 0
    assert D.anomaly_groups([]) == 0


def test_read_formats(tmp_path):
    v, lab = [1.5, 2.5, 3.5], [0, 2, 0]           # any label > 0 counts as anomalous
    for path, kw in [(tmp_path / "a.out", {}),
                     (tmp_path / "b.csv", {"header": "Data,Label"}),
                     (tmp_path / "c.txt", {"sep": " "}),
                     (tmp_path / "d.csv", {"header": "timestamp,value,label"})]:
        if path.name == "d.csv":
            path.write_text("timestamp,value,label\n10,1.5,0\n11,2.5,2\n12,3.5,0\n")
        else:
            write_out(path, v, lab, **kw)
        s = D.load_series(str(path))
        np.testing.assert_allclose(s.values, v)
        np.testing.assert_array_equal(s.labels, [0, 1, 0])


def test_nan_fill(tmp_path):
    p = tmp_path / "n.out"
    p.write_text("1.0,0\nnan,0\n3.0,1\n,0\n")
    s = D.load_series(str(p))
    np.testing.assert_allclose(s.values, [1.0, 2.0, 3.0, 3.0])
    assert s.nan_filled == 2


def test_index_and_dotted_names(data_env):
    index = D.build_index()
    assert set(index) == {"WSD_94", "WSD_37", "stock0.25_5", "9.374_col_3", "README"}
    s = D.load_series("stock0.25_5", index)        # dotted name resolved via the index
    assert s.name == "stock0.25_5" and len(s) == 2000
    meta = json.loads((data_env / "index.json").read_text())
    assert all(not v.startswith("/") and ":" not in v for v in meta["series"].values())  # relative


def test_index_records_duplicates(data_env):
    write_out(data_env / "raw" / "v1" / "WSD_94.out", [1.0, 2.0], [0, 1])
    D.build_index()
    meta = json.loads((data_env / "index.json").read_text())
    assert "WSD_94" in meta["duplicates"]


def test_selection_criteria(data_env):
    D.build_index()
    selected = D.select_datasets()
    assert sorted(d["name"] for d in selected) == ["9.374_col_3", "WSD_94"]
    meta = json.loads((data_env / "selected_datasets.json").read_text())
    assert "README" in meta["unreadable"]
    assert meta["paper_named_status"]["WSD_37"] == "fails"        # single group
    assert meta["paper_named_status"]["stock0.25_5"] == "fails"   # no test anomalies
    assert meta["paper_named_status"]["WSD_94"] == "passes"
    assert meta["paper_named_status"]["NAB_data4"] == "missing"
    assert (data_env / "catalog.csv").exists()


def test_check_paper_suggests(data_env):
    write_out(data_env / "raw" / "x" / "001_WSD_id_79_ABC.csv", [1.0, 2.0], [0, 1])
    D.build_index()
    missing = D.check_paper()
    assert "WSD_94" not in missing and "9.374_col_3" not in missing
    assert len(missing) == len(paper.core_set()) - 4
    assert any("WSD" in m for m in missing["WSD_79"]) or missing["WSD_79"] == []


def test_resolve_set(data_env):
    assert D.resolve_set("core") == paper.core_set()
    assert len(D.resolve_set("core")) == 21
    assert D.resolve_set(" a, b ,") == ["a", "b"]
    D.build_index(); D.select_datasets()
    assert D.resolve_set("selected") == ["9.374_col_3", "WSD_94"]
    ext = D.resolve_set("extended")
    assert ext[:21] == paper.core_set() and ext == D.resolve_set("extended")   # deterministic
