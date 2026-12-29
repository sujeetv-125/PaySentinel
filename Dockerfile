FROM python:3.12-slim

WORKDIR /code

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY merchant_mock ./merchant_mock
COPY simulator ./simulator
COPY scripts/prune.py scripts/reset_demo.py ./scripts/

RUN useradd --system --uid 10001 appuser
USER appuser

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
