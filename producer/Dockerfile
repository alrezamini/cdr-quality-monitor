# PLACEHOLDER image for the producer.
# Owner: producer colleague. Replace app.py and add requirements.txt.
FROM python:3.12-slim

WORKDIR /app

# Uncomment these lines when requirements.txt is available:
# COPY requirements.txt .
# RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .

# Do not run the container as root.
RUN useradd --create-home appuser
USER appuser

CMD ["python", "-u", "app.py"]
