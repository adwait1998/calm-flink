import json
from pathlib import Path

from calm_bench.dashboard_check import iter_targets, render, structure_errors

DASH = Path(__file__).resolve().parents[2] / "infra" / "grafana" / "dashboards" / "calm-pipeline.json"


def test_dashboard_structure_is_valid():
    d = json.loads(DASH.read_text(encoding="utf-8"))
    assert d["uid"] == "calm-pipeline"
    assert structure_errors(d) == []
    titles = {t for t, _, _ in iter_targets(d)}
    # the six views the Phase 1 acceptance asks for
    for need in ("Records in", "Windows emitted", "Forecast latency", "Late points",
                 "Kafka source lag", "Checkpoint duration"):
        assert need in titles


def test_render_replaces_every_variable():
    d = json.loads(DASH.read_text(encoding="utf-8"))
    for _, _, expr in iter_targets(d):
        assert "$" not in render(expr, 600), expr


def test_structure_errors_catch_overlap_and_missing_queries():
    d = {"panels": [
        {"id": 1, "type": "timeseries", "title": "a", "gridPos": {"x": 0, "y": 0, "w": 12, "h": 4},
         "datasource": {"uid": "prometheus"}, "targets": [{"expr": "up"}]},
        {"id": 1, "type": "timeseries", "title": "b", "gridPos": {"x": 6, "y": 2, "w": 12, "h": 4},
         "datasource": {"uid": "other"}, "targets": []}]}
    errs = " ".join(structure_errors(d))
    assert "duplicate panel id" in errs and "overlaps a" in errs
    assert "not the provisioned Prometheus" in errs and "no queries" in errs


def test_phase2_panels_are_optional_and_others_are_not():
    from calm_bench.dashboard_check import failed
    d = json.loads(DASH.read_text(encoding="utf-8"))
    rows = {(t, ref): row for t, ref, _, row in iter_targets(d, with_row=True)}
    assert "(Phase 2)" in rows[("Judge latency", "A")] and "(Phase 2)" not in rows[("Forecast latency", "A")]
    assert not failed({"panel": "Judge spend", "error": "", "points": 0, "optional": True})
    assert failed({"panel": "Records in", "error": "", "points": 0, "optional": False})
