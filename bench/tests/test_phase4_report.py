import json

import pytest

from calm_bench import paper, phase4, phase4_report


def test_verdict_rules():
    assert phase4_report.c1_verdict([0.1, 0.2, -0.05]) == "supported"
    assert phase4_report.c1_verdict([0.1, -0.2, -0.05]) == "not reproduced"
    assert phase4_report.c1_verdict([0.01, 0.02, -0.5]) == "mixed"          # most better, mean worse
    assert phase4_report.c2_verdict(15, 20) == "supported"
    assert phase4_report.c2_verdict(10, 20) == "not reproduced"
    assert phase4_report.c2_verdict(12, 20) == "partly reproduced"
    assert phase4_report.c2_verdict(12, 19) == "incomplete"


def test_report_end_to_end(tmp_path):
    pytest.importorskip("matplotlib")
    names = [paper.ALIASES.get(n, n) for n in paper.TABLE2] + ["WSD_94", "extra_a", "extra_b"]
    budget = [{"dataset": s, "flagged": 100 + i, "batches_max": i, "train": 1000 * i} for i, s in enumerate(names)]
    (tmp_path / "budget.json").write_text(json.dumps(budget))
    for i, s in enumerate(names):
        d = 0.05 if i % 3 else -0.04
        phase4.write_result({"series": s, "status": "ok", "finished": "2026-12-05T00:00:00", "run_id": f"r{i}",
                             "paper_name": paper.paper_name(s), "orig_auc": 0.55, "tuned_auc": 0.55 + d, "delta": d,
                             "paper_delta": None if paper.paper_name(s) is None else
                             (paper.TABLE2.get(paper.paper_name(s), (0, 0.05))[1] - paper.TABLE2.get(paper.paper_name(s), (0, 0.05))[0]),
                             "final_version": "v2", "versions": 2, "batches": 2, "flagged": 10, "keep": 6, "remove": 4,
                             "judge_usd": 0.01, "llm_calls": 9, "finetune_wall_s": 100, "val_loss_worse": 1,
                             "stream_points": 1000, "base_scored_points": 800, "base_scored_frac": 0.8, "wall_s": 600},
                            tmp_path / f"r{i}")
    out = phase4_report.run(tmp_path, names, tmp_path / "report")
    text = out.read_text(encoding="utf-8")
    assert "Series finished: **23 of 23**" in text and "**supported**" in text
    assert "| 9.374_col_3 | 0.499 | 0.851 | +0.352 |" in text
    assert text.count("| … | | | | |") == 1                       # 23 series: top 10, gap, bottom 10
    assert (tmp_path / "report" / phase4_report.FIG5).stat().st_size > 10_000
    assert (tmp_path / "report" / phase4_report.DELTA_FIG).stat().st_size > 10_000
