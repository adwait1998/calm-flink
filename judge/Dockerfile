# The LLM judge (Phase 2). Network-bound, no GPU, so it runs in the compose stack.
FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml ./
COPY calm_judge ./calm_judge
RUN pip install --no-cache-dir .
ENV PYTHONUNBUFFERED=1 PYTHONUTF8=1 CALM_JUDGE_CACHE=/data/judge-cache.sqlite
EXPOSE 8001
ENTRYPOINT ["python", "-m", "calm_judge"]
CMD ["serve"]
