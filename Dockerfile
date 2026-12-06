FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY run.py ./
COPY wb_sync ./wb_sync
COPY examples ./examples

RUN mkdir -p /app/exchange /app/data /app/logs

EXPOSE 8000

CMD ["python", "run.py"]
