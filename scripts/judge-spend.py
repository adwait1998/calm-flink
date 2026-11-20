# Read-only: what the judge has spent, from its SQLite cache. Piped into the judge container
# by judge-spend.ps1 (python - < this file).
import os
import sqlite3

db = sqlite3.connect(os.environ.get("CALM_JUDGE_CACHE", "/data/judge-cache.sqlite"))
print("runs (judge accounting, every LLM call):")
print(f"  {'run_id':<28}{'requests':>9}{'hits':>7}{'calls':>7}{'in_tok':>10}{'out_tok':>9}{'usd':>10}")
tot = [0, 0, 0, 0, 0, 0.0]
for r in db.execute("SELECT run_id, requests, cache_hits, llm_calls, input_tokens, output_tokens, usd "
                    "FROM runs ORDER BY updated_at"):
    print(f"  {r[0]:<28}{r[1]:>9}{r[2]:>7}{r[3]:>7}{r[4]:>10}{r[5]:>9}{r[6]:>10.4f}")
    tot = [a + b for a, b in zip(tot, r[1:])]
print(f"  {'TOTAL':<28}{tot[0]:>9}{tot[1]:>7}{tot[2]:>7}{tot[3]:>10}{tot[4]:>9}{tot[5]:>10.4f}")
print("cached verdicts by model:")
for r in db.execute("SELECT model, prompt_version, COUNT(*), SUM(input_tokens), SUM(output_tokens), SUM(usd) "
                    "FROM verdicts GROUP BY model, prompt_version ORDER BY model"):
    print(f"  {r[0]:<30}{r[1]:<4}{r[2]:>7} verdicts {r[3] or 0:>10} in {r[4] or 0:>9} out  ${r[5] or 0:.4f}")
