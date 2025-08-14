FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=on

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /app/requirements.txt
RUN pip install --upgrade pip \
    && pip install faust-streaming==0.10.13 aiokafka==0.8.1 kafka-python==2.0.2 mode-streaming==0.3.1 \
    && pip install -r /app/requirements.txt

COPY app /app/app

EXPOSE 6066

ENV FAUST_WEB_PORT=6066

CMD ["faust", "-A", "app.main", "worker", "-l", "info", "-p", "6066"]


