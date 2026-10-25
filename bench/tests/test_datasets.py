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
    ("9_3_500000_74.test_col_3.csv", "9_3_500000_74.test_col_3"),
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
    assert set(index) == {"WSD_94", "WSD_37", "stock_pointg_10000_0.25_5",
                          "9_3_500000_74.test_col_3", "README"}
    s = D.load_series("stock_pointg_10000_0.25_5", index)   # dotted name resolved via the index
    assert s.name == "stock_pointg_10000_0.25_5" and len(s) == 2000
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
    assert sorted(d["name"] for d in selected) == ["9_3_500000_74.test_col_3", "WSD_94"]
    meta = json.loads((data_env / "selected_datasets.json").read_text())
    assert "README" in meta["unreadable"]
    assert meta["paper_named_status"]["WSD_37"] == "fails"        # single group
    assert "stock_pointg_10000_0.25_5" not in meta["paper_named_status"]   # rejected candidate
    assert meta["paper_named_status"]["WSD_94"] == "passes"
    assert meta["paper_named_status"]["NAB_data_KnownCause_4"] == "missing"
    assert (data_env / "catalog.csv").exists()


def test_check_paper_suggests(data_env):
    D.build_index()
    missing = D.check_paper()
    assert "WSD_94" not in missing and "WSD_37" not in missing
    assert not any(k.startswith("9.374_col_3") for k in missing)      # alias resolved
    assert "stock0.25_5 -> stock_pointg_20000_0.25_5" in missing      # fake release has the 10000 one
    assert "WSD_183" in missing and any("WSD" in m for m in missing["WSD_183"])


def test_paper_name_mapping():
    assert len(paper.paper_names()) == 21
    core = paper.core_set()
    assert len(core) == 21 and len(set(core)) == 21
    assert paper.paper_name("9_3_500000_74.test_col_3") == "9.374_col_3"
    assert paper.orig_auc("9_3_500000_74.test_col_3") == 0.499
    assert paper.orig_auc("NAB_data_KnownCause_4") == 0.503
    assert paper.orig_auc("NAB_data_Traffic_4") is None              # rejected candidate
    assert paper.paper_name("stock_pointg_20000_0.15_2") == "stock0.15_2"
    assert not paper.is_ambiguous("NAB_data_KnownCause_4") and not paper.AMBIGUOUS
    assert paper.orig_auc("WSD_94") == 0.5436 and paper.orig_auc("nope") is None


def test_resolve_set(data_env):
    assert D.resolve_set("core") == paper.core_set()
    assert D.resolve_set(" a, b ,") == ["a", "b"]
    D.build_index(); D.select_datasets()
    assert D.resolve_set("selected") == ["9_3_500000_74.test_col_3", "WSD_94"]
    ext = D.resolve_set("extended")
    n = len(paper.core_set())
    assert ext[:n] == paper.core_set() and ext == D.resolve_set("extended")   # deterministic
