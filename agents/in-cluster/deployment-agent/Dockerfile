# Build context: agents/  (az acr build -f in-cluster/deployment-agent/Dockerfile .)
FROM python:3.13-slim AS build
WORKDIR /build
COPY pyproject.toml ./
COPY shared-contracts ./shared-contracts
COPY in-cluster/shared ./in-cluster/shared
RUN pip install --no-cache-dir --prefix=/install ".[in-cluster]"

FROM python:3.13-slim
# kopf derives its identity from the username, so the UID needs a passwd entry
RUN groupadd -g 10001 agent && useradd -u 10001 -g 10001 -M -d /app -s /usr/sbin/nologin agent
COPY --from=build /install /usr/local
COPY in-cluster/deployment-agent/src /app
ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
USER 10001:10001
EXPOSE 8080 9000
# agents: AgentEvent inbox + approvals; web-apps: rollout watch on Deployments
ENTRYPOINT ["kopf", "run", "--standalone", "--namespace=agents", "--namespace=web-apps", "--liveness=http://0.0.0.0:8080/healthz", "-m", "deployment_agent.main"]
