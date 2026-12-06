# Reads the calm.scores Iceberg table (D-22). The table stores absolute paths (file:/warehouse/...),
# so the scorer runs where the warehouse volume is mounted at that same path. calm_bench itself is
# mounted from the repo (PYTHONPATH), so code changes need no rebuild.
#   docker compose run --rm scorer pipeline-auc --source iceberg --set WSD_94 --run-id <run>
FROM python:3.11-slim
RUN pip install --no-cache-dir "numpy==2.4.6" "pandas==3.1.1" "scikit-learn==1.9.1" "pyiceberg[pyarrow]==0.12.0" "matplotlib==3.10.9"
ENV PYTHONPATH=/repo/bench \
    CALM_ROOT=/repo \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUTF8=1
WORKDIR /repo
ENTRYPOINT ["python", "-m", "calm_bench"]
