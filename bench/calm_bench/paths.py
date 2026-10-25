"""Repo-relative locations for data and run outputs."""
from __future__ import annotations

import os
from pathlib import Path


def repo_root() -> Path:
    """CALM_ROOT if set, else the nearest ancestor of cwd holding DEVIATIONS.md, else cwd."""
    env = os.environ.get("CALM_ROOT")
    if env:
        return Path(env).resolve()
    here = Path.cwd().resolve()
    for p in (here, *here.parents):
        if (p / "DEVIATIONS.md").exists():
            return p
    return here


def data_dir() -> Path:
    return Path(os.environ.get("CALM_DATA_DIR") or repo_root() / "data")


def runs_dir() -> Path:
    return Path(os.environ.get("CALM_RUNS_DIR") or repo_root() / "runs")
