FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
&& rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --upgrade pip \
&& pip install -r requirements.txt

COPY ./app ./app
COPY ./orchestration ./orchestration
COPY ./dbt ./dbt
COPY ./monitoring ./monitoring
COPY ./dashboards ./dashboards

# Confirmed entrypoint: app/main.py
CMD ["python", "-m", "app.main"]
