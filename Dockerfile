FROM python:3.13-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY pyproject.toml README.md ./
COPY src ./src
COPY catalog ./catalog
COPY semthread.example.yaml ./semthread.yaml

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir ".[es]"

EXPOSE 8000

CMD ["semthread", "serve", "--host", "0.0.0.0", "--port", "8000"]
