# Operator console: reads the nodes and serves the console page and read API.
# Pure Python standard library; the PyO3 extension is not needed.
# Built from the workspace root: docker build -f docker/console.Dockerfile .
FROM python:3.12-slim
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin agentnet
WORKDIR /app
COPY python/agentnet ./agentnet
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1 CONSOLE_LISTEN=0.0.0.0:8080
USER agentnet
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2)"]
ENTRYPOINT ["python", "-m", "agentnet.console"]
