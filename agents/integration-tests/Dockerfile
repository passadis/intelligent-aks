# Integration tests (Step 19). Build context: agents/  (docker build -f integration-tests/Dockerfile .)
# One image, two roles: the test runner (pytest, run.sh starts it as Jobs) and the test workload
# (python -m e2e.workload serve|crash|oom|load) the scenarios deploy into web-apps.
FROM python:3.13-slim AS build
RUN pip install --no-cache-dir --prefix=/install "kubernetes>=31.0.0" "httpx>=0.27,<1" "pytest>=8.3"

FROM python:3.13-slim
RUN groupadd -g 10001 e2e && useradd -u 10001 -g 10001 -M -d /app -s /usr/sbin/nologin e2e
COPY --from=build /install /usr/local
COPY integration-tests/src /app
COPY integration-tests/tests /app/tests
ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
USER 10001:10001
# read-only root filesystem: no pytest cache, no bytecode
ENTRYPOINT ["python", "-m", "pytest", "-p", "no:cacheprovider", "-o", "addopts=", "-s", "-v", "--tb=short", "-rA"]
CMD ["tests"]
