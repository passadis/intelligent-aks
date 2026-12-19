# Build context: agents/  (az acr build -f in-cluster/ops-portal/Dockerfile .)
FROM python:3.13-slim AS build
WORKDIR /build
COPY pyproject.toml ./
COPY shared-contracts ./shared-contracts
COPY in-cluster/shared ./in-cluster/shared
RUN pip install --no-cache-dir --prefix=/install ".[portal]"

FROM python:3.13-slim
RUN groupadd -g 10001 portal && useradd -u 10001 -g 10001 -M -d /app -s /usr/sbin/nologin portal
COPY --from=build /install /usr/local
COPY in-cluster/ops-portal/src /app
ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
USER 10001:10001
EXPOSE 8000
# 127.0.0.1 only: the oauth2-proxy sidecar (Entra sign-in) is the only way in
ENTRYPOINT ["uvicorn", "ops_portal.app:app", "--host", "127.0.0.1", "--port", "8000", "--proxy-headers", "--no-server-header"]
