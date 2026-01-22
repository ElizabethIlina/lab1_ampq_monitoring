FROM python:3.11-slim

WORKDIR /app

# Avoid writing pyc, ensure logs show up immediately
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY features.py .
COPY data ./data

CMD ["python", "features.py"]
