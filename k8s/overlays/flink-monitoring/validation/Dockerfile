FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ingest_pb2.py server.py campaign.py ./
CMD ["python", "server.py"]
