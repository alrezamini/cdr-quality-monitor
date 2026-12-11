# Read-only CDR API. Standard library only, so the build needs no pip download.
FROM python:3.12-slim
WORKDIR /app
COPY app.py .
USER nobody
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=5s --retries=6 --start-period=5s \
    CMD ["python3", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=4)"]
CMD ["python3", "-I", "-u", "/app/app.py"]
