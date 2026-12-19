# Build context: agents/  (az acr build -f out-of-cluster/security-agent/Dockerfile .)
# Runs on Azure Container Apps (FastAPI); reuses the shared framework (shared-contracts + agent_shared).
# Trivy (pinned release, checksum-verified) scans running images Defender for Containers has no results for.
FROM python:3.13-slim AS build
WORKDIR /build
COPY pyproject.toml ./
COPY shared-contracts ./shared-contracts
COPY in-cluster/shared ./in-cluster/shared
RUN pip install --no-cache-dir --prefix=/install ".[out-of-cluster]"

FROM python:3.13-slim AS trivy
ARG TRIVY_VERSION=0.77.0
ARG TRIVY_SHA256=c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6
ADD https://github.com/aquasecurity/trivy/releases/download/v${TRIVY_VERSION}/trivy_${TRIVY_VERSION}_Linux-64bit.tar.gz /tmp/trivy.tar.gz
RUN echo "${TRIVY_SHA256}  /tmp/trivy.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/trivy.tar.gz -C /usr/local/bin trivy \
    && /usr/local/bin/trivy --version

FROM python:3.13-slim
RUN groupadd -g 10001 agent && useradd -u 10001 -g 10001 -M -d /app -s /usr/sbin/nologin agent
COPY --from=build /install /usr/local
COPY --from=trivy /usr/local/bin/trivy /usr/local/bin/trivy
COPY out-of-cluster/security-agent/src /app
ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TRIVY_CACHE_DIR=/tmp/trivy \
    TRIVY_NO_PROGRESS=true \
    TRIVY_DISABLE_VEX_NOTICE=true
WORKDIR /app
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["uvicorn", "security_agent.main:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
