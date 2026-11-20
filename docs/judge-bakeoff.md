# Choosing a local judge model (2026-11-20)

The judge can run on a local model through Ollama (`CALM_JUDGE_LLM=ollama`) instead of Claude.
`scripts\judge-bakeoff.cmd` plays seven cases through each model installed on the development laptop
(RTX 3050 Ti Laptop GPU, 4 GB VRAM): the paper's §3.5 CPU example and its mirror (the Phase 2 golden
cases), plus five harder synthetic ones (`judge/calm_judge/golden.py`). Same prompt (v1) and JSON
schema as the Claude judge; temperature 0, seed 42, thinking off for qwen3. One untimed warm-up call
loads the model first; times are per judgment.

**With TimesFM on the same GPU** (as in a pipeline run), context 4,096:

| Model (Ollama) | Right (of 7) | Golden pair | s / judgment | Notes |
|---|---|---|---|---|
| qwen3:4b (2.5 GB) | 5 | passes | 22.9 | misses the level drop and the decaying burst; partly on CPU |
| phi4-mini 3.8B (2.5 GB) | 5 | **fails** the mirror | 8.7 | calls a spike that returns to baseline KEEP |
| gemma3:4b (3.3 GB) | 4 | **fails** the mirror | 11.2 | answers KEEP with 0.95 almost always |
| qwen3:1.7b (1.4 GB) | 3 | **fails** the mirror | 5.4 | KEEP for 6 of 7 |

**qwen3:4b with the GPU to itself** (TimesFM on the CPU), context 2,048: **6 / 7**, passes the golden
pair, misses only the burst that decays back within five points. **19.9 s per judgment**, about
13 tokens/s for answers of ~250 tokens.

| Case | Expected | qwen3:4b (GPU alone, 2K ctx) |
|---|---|---|
| CPU 30% → 95% → settles at 60% (paper) | KEEP | KEEP 0.95 |
| CPU 30% → 95% → back to 30% (mirror) | REMOVE | REMOVE 0.85 |
| noisy ~50, spike to 90, back to ~50 | REMOVE | REMOVE 0.85 |
| level ~80, drop to 20, settles at ~45 | KEEP | KEEP 0.95 |
| 12-step seasonal cycle, one point at 95 | REMOVE | REMOVE 0.95 |
| flat ~10, burst to 25 decaying in 5 points | REMOVE | KEEP 0.85 |
| flat ~100, a steady ramp starts | KEEP | KEEP 0.95 |

Takeaways:
- Only qwen3:4b is usable on this GPU: the smaller models lean to KEEP and fail the paper's own mirror case.
- It is slow: WSD_94's first 80% has 1,237 flagged points, about 7 hours at 20 s each.
- Seven cases are a smoke test, not an evaluation; the 20-verdict hand check on real data is the evaluation.
