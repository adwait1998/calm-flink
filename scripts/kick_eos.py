"""Emergency tool: re-send end of stream with a later timestamp to every ts.raw partition, for the run
in runs/logs/phase3-run-latest.log (or argv[1]). Carries no data: Flink drops end-of-stream records
after reading their timestamp. It advances event time once more if a run stalls after its end of
stream; the cause of the one stall seen so far is fixed (D-31), and this tool was not needed for any
reported run."""
import json
import re
import sys
from pathlib import Path

from confluent_kafka import Producer

repo = Path(__file__).resolve().parents[1]
run_id = sys.argv[1] if len(sys.argv) > 1 else re.search(
    r"run id: (\S+)", (repo / "runs/logs/phase3-run-latest.log").read_text(encoding="utf-8-sig")).group(1)
p = Producer({"bootstrap.servers": "localhost:19092"})
parts = sorted(p.list_topics("ts.raw", timeout=10).topics["ts.raw"].partitions)
ts = (1 << 60) + 1_000_000
for part in parts:
    p.produce("ts.raw", value=json.dumps({"run_id": run_id, "series_id": f"__eos__kick{part}", "ts": ts,
                                          "value": 0.0, "seq": -1, "eos": True}).encode(), partition=part)
print("unflushed:", p.flush(15), "run", run_id, "partitions", parts, "ts", ts)
