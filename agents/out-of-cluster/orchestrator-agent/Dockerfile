# Build context: agents/  (az acr build -f out-of-cluster/orchestrator-agent/Dockerfile .)
# Runs on Azure Container Apps (FastAPI); reuses the shared framework (shared-contracts + agent_shared).
FROM python:3.13-slim AS build
WORKDIR /build
COPY pyproject.toml ./
COPY shared-contracts ./shared-contracts
COPY in-cluster/shared ./in-cluster/shared
RUN pip install --no-cache-dir --prefix=/install ".[out-of-cluster]"

FROM python:3.13-slim
RUN groupadd -g 10001 agent && useradd -u 10001 -g 10001 -M -d /app -s /usr/sbin/nologin agent
COPY --from=build /install /usr/local
COPY out-of-cluster/orchestrator-agent/src /app
ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["uvicorn", "orchestrator_agent.main:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
