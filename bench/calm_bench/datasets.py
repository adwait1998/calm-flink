"""TSB-UAD v2: download, index, load, and the paper's selection criteria (§4.1)."""
from __future__ import annotations

import difflib
import json
import random
import sys
import urllib.request
import zipfile
from pathlib import Path

import numpy as np

from . import paper
from .paths import data_dir
from .series import Series
from .split import split_index

DATA_SUFFIXES = (".out", ".csv", ".txt")
# Stripped to get a series name; compound suffixes first.
_NAME_SUFFIXES = (".test.out", ".train.out", ".out", ".csv", ".txt")
_VALUE_COLS = ("value", "values", "data", "val", "x")
_LABEL_COLS = ("label", "labels", "is_anomaly", "anomaly", "y")


# --------------------------------------------------------------------------- download

def download(url: str = paper.TSB_UAD_V2_URL, dest: Path | None = None,
             zip_path: Path | None = None, force: bool = False) -> Path:
    """Fetch and extract the release into data/raw/<zip stem>/. Returns the extract dir.

    If the zip is already present (or passed as zip_path, e.g. downloaded in a browser),
    the download is skipped.
    """
    dest = Path(dest or data_dir() / "raw")
    dest.mkdir(parents=True, exist_ok=True)
    zpath = Path(zip_path) if zip_path else dest / Path(url).name
    if force or not zpath.exists():
        tmp = zpath.with_name(zpath.name + ".part")
        print(f"Downloading {url}\n  -> {zpath}")
        req = urllib.request.Request(url, headers={"User-Agent": "calm-bench/0.1"})
        tty = sys.stdout.isatty()
        with urllib.request.urlopen(req, timeout=60) as r, open(tmp, "wb") as f:
            total = int(r.headers.get("Content-Length") or 0)
            done, last = 0, 0
            while chunk := r.read(1 << 20):
                f.write(chunk)
                done += len(chunk)
                msg = f"  {done / 1e6:,.0f} / {total / 1e6:,.0f} MB" if total else f"  {done / 1e6:,.0f} MB"
                if tty:
                    print("\r" + msg, end="", flush=True)
                elif done - last >= 100_000_000:     # logs: one line per 100 MB
                    print(msg, flush=True)
                    last = done
        print(f"  downloaded {done / 1e6:,.0f} MB")
        tmp.replace(zpath)
    extract_dir = dest / zpath.stem
    marker = extract_dir / ".extracted"
    if force or not marker.exists():
        print(f"Extracting -> {extract_dir}")
        with zipfile.ZipFile(zpath) as z:
            z.extractall(extract_dir)
        marker.write_text(str(zpath), encoding="utf-8")
    return extract_dir


# --------------------------------------------------------------------------- index

def series_name(path: str | Path) -> str:
    """Series name = file name without its data extension (D-11)."""
    name = Path(path).name
    low = name.lower()
    for suffix in _NAME_SUFFIXES:
        if low.endswith(suffix):
            return name[: -len(suffix)]
    return Path(path).stem


def _index_path() -> Path:
    return data_dir() / "index.json"


def build_index(root: Path | None = None, write: bool = True) -> dict[str, str]:
    """Map series name -> path relative to data_dir(). First occurrence wins; dupes recorded."""
    base = data_dir()
    root = Path(root or base / "raw")
    index: dict[str, str] = {}
    dupes: dict[str, list[str]] = {}
    for p in sorted(root.rglob("*")):
        if not p.is_file() or p.name.startswith(".") or "__MACOSX" in p.parts:
            continue
        if not p.name.lower().endswith(DATA_SUFFIXES):
            continue
        try:
            rel = p.relative_to(base).as_posix()
        except ValueError:
            rel = p.as_posix()
        name = series_name(p)
        if name in index:
            dupes.setdefault(name, [index[name]]).append(rel)
            continue
        index[name] = rel
    if write:
        _index_path().parent.mkdir(parents=True, exist_ok=True)
        _index_path().write_text(json.dumps(
            {"root": root.as_posix(), "count": len(index), "duplicates": dupes, "series": index},
            indent=1), encoding="utf-8")
    if dupes:
        print(f"note: {len(dupes)} series names occur in more than one file; first path kept "
              f"(see {_index_path()})")
    return index


def load_index() -> dict[str, str]:
    p = _index_path()
    if not p.exists():
        return build_index()
    return json.loads(p.read_text(encoding="utf-8"))["series"]


def resolve(name: str, index: dict[str, str] | None = None) -> Path:
    p = Path(name)
    if p.suffix.lower() in DATA_SUFFIXES and p.exists():
        return p
    index = index if index is not None else load_index()
    if name not in index:
        raise KeyError(name)
    rel = Path(index[name])
    return rel if rel.is_absolute() else data_dir() / rel


# --------------------------------------------------------------------------- load

def _fill_nans(values: np.ndarray) -> tuple[np.ndarray, int]:
    """Linear interpolation over NaNs; edges take the nearest finite value (D-09)."""
    bad = ~np.isfinite(values)
    n_bad = int(bad.sum())
    if n_bad == 0:
        return values, 0
    if n_bad == len(values):
        raise ValueError("series has no finite values")
    idx = np.arange(len(values))
    out = values.copy()
    out[bad] = np.interp(idx[bad], idx[~bad], values[~bad])
    return out, n_bad


def _read_table(path: Path) -> tuple[np.ndarray, np.ndarray]:
    import pandas as pd

    with open(path, encoding="utf-8", errors="replace") as f:
        first = f.readline().strip()
    sep = "," if "," in first else r"\s+"
    tokens = first.split(",") if sep == "," else first.split()
    try:
        [float(t) for t in tokens]
        header = None
    except ValueError:
        header = 0
    df = pd.read_csv(path, sep=sep, header=header)
    if df.shape[1] < 2:
        raise ValueError(f"{path}: expected value and label columns, found {df.shape[1]}")
    if header is None:
        vcol, lcol = df.columns[0], df.columns[-1]
    else:
        lower = {str(c).strip().lower(): c for c in df.columns}
        lcol = next((lower[c] for c in _LABEL_COLS if c in lower), df.columns[-1])
        vcol = next((lower[c] for c in _VALUE_COLS if c in lower), None)
        if vcol is None:
            numeric = [c for c in df.columns
                       if c != lcol and pd.api.types.is_numeric_dtype(df[c])]
            if not numeric:
                raise ValueError(f"{path}: no numeric value column")
            vcol = numeric[0]
    values = pd.to_numeric(df[vcol], errors="coerce").to_numpy(dtype=np.float64)
    labels = pd.to_numeric(df[lcol], errors="coerce").fillna(0).to_numpy()
    return values, (labels > 0).astype(np.int8)


def load_series(name: str, index: dict[str, str] | None = None) -> Series:
    """Load by series name (via the index) or by a direct file path."""
    p = Path(name)
    # Series names contain dots ("stock0.25_5"), so only known data extensions mean "a file".
    is_file = p.suffix.lower() in DATA_SUFFIXES and p.exists()
    path = p if is_file else resolve(name, index)
    values, labels = _read_table(path)
    values, n_filled = _fill_nans(values)
    return Series(series_name(path) if is_file else name, values, labels,
                  interval=1, source=str(path), nan_filled=n_filled)


# --------------------------------------------------------------------------- selection

def anomaly_groups(labels) -> int:
    """Number of contiguous runs of anomalous points."""
    lab = np.asarray(labels) > 0
    if not lab.any():
        return 0
    return int((lab & ~np.r_[False, lab[:-1]]).sum())


def describe(series: Series, frac: float = paper.SPLIT_FRAC) -> dict:
    k = split_index(len(series), frac)
    lab = series.labels
    return {
        "name": series.name,
        "length": len(series),
        "interval": series.interval,
        "split": k,
        "anomaly_points": int(lab.sum()),
        "anomaly_groups": anomaly_groups(lab),
        "train_anomaly_points": int(lab[:k].sum()),
        "test_anomaly_points": int(lab[k:].sum()),
        "test_anomaly_groups": anomaly_groups(lab[k:]),
        "nan_filled": series.nan_filled,
    }


def passes_criteria(d: dict, min_groups: int = 2) -> bool:
    """§4.1: (1) multiple labeled anomaly groups, (2) anomalies in the final 20%."""
    return d["anomaly_groups"] >= min_groups and d["test_anomaly_points"] > 0


def _selection_path() -> Path:
    return data_dir() / "selected_datasets.json"


def select_datasets(index: dict[str, str] | None = None, frac: float = paper.SPLIT_FRAC,
                    min_groups: int = 2, write: bool = True) -> list[dict]:
    """Describe every indexed series, apply the paper's criteria, write the selection."""
    index = index if index is not None else load_index()
    rows, unreadable = [], {}
    for i, name in enumerate(sorted(index)):
        try:
            d = describe(load_series(name, index), frac)
        except Exception as e:  # README/metadata files, malformed tables
            unreadable[name] = f"{type(e).__name__}: {e}"
            continue
        d["passes"] = passes_criteria(d, min_groups)
        rows.append(d)
        if (i + 1) % 250 == 0:
            print(f"  described {i + 1}/{len(index)}")
    selected = [d for d in rows if d["passes"]]
    by_name = {d["name"]: d for d in rows}
    paper_status = {n: ("missing" if n not in by_name else
                        "passes" if by_name[n]["passes"] else "fails")
                    for n in paper.core_set()}
    if write:
        import pandas as pd

        data_dir().mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_csv(data_dir() / "catalog.csv", index=False)
        _selection_path().write_text(json.dumps({
            "criteria": {"min_anomaly_groups": min_groups, "test_frac": round(1 - frac, 6),
                         "min_test_anomaly_points": 1},
            "described": len(rows), "unreadable": unreadable,
            "count": len(selected),
            "paper_text_count": paper.DATASETS_TEXT_COUNT,
            "paper_fig5_count": paper.DATASETS_FIG5_COUNT,
            "paper_named_status": paper_status,
            "selected": selected,
        }, indent=1), encoding="utf-8")
    print(f"{len(selected)} of {len(rows)} readable series pass the criteria "
          f"(paper: {paper.DATASETS_TEXT_COUNT} in text, {paper.DATASETS_FIG5_COUNT} in Fig. 5); "
          f"{len(unreadable)} unreadable files skipped")
    failing = {n: s for n, s in paper_status.items() if s != "passes"}
    if failing:
        print(f"paper-named series not passing: {failing}")
    return selected


def load_selection() -> list[str]:
    p = _selection_path()
    if not p.exists():
        raise FileNotFoundError(f"{p} not found; run `python -m calm_bench select` first")
    return [d["name"] for d in json.loads(p.read_text(encoding="utf-8"))["selected"]]


def check_paper(index: dict[str, str] | None = None) -> dict[str, list[str]]:
    """Paper series whose mapped file(s) are missing -> close-match suggestions.
    Empty dict = every paper series (and every ambiguous candidate) is present."""
    index = index if index is not None else load_index()
    names = list(index)
    missing = {}
    for n in paper.paper_names():
        files = paper.AMBIGUOUS.get(n, [paper.ALIASES.get(n, n)])
        for f in files:
            if f not in index:
                contains = [m for m in names if f.lower() in m.lower()][:5]
                missing[f if f == n else f"{n} -> {f}"] = (
                    contains or difflib.get_close_matches(f, names, n=5, cutoff=0.6))
    return missing


# --------------------------------------------------------------------------- benchmark sets

def resolve_set(spec: str, seed: int = 42, target: int = paper.DATASETS_TEXT_COUNT) -> list[str]:
    """core | paper: files for the paper's 21 named series (ambiguous names expand to every
    candidate). selected: all passing. extended: core + a seeded sample of passing series so
    that paper series + sample = `target` (D-15). Anything else: comma-separated names."""
    if spec in ("core", "paper"):
        return paper.core_set()
    if spec == "selected":
        return load_selection()
    if spec == "extended":
        core = paper.core_set()
        pool = sorted(set(load_selection()) - set(core))
        k = max(0, min(len(pool), target - len(paper.paper_names())))
        extra = random.Random(seed).sample(pool, k=k)
        return core + sorted(extra)
    return [s.strip() for s in spec.split(",") if s.strip()]
