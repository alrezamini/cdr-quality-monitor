# PLACEHOLDER image for the dashboard.
# Owner: Hadoop and dashboard colleague. Replace app.py and add requirements.txt.
# The real dashboard must answer HTTP GET /health with status 200.
FROM python:3.12-slim

WORKDIR /app

# Uncomment these lines when requirements.txt is available:
# COPY requirements.txt .
# RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .

RUN useradd --create-home appuser
USER appuser

CMD ["python", "-u", "app.py"]
