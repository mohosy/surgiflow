FROM python:3.12-slim

WORKDIR /app
COPY services/telemetry-sim/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY services/telemetry-sim/producer.py ./producer.py
COPY schemas /app/schemas

ENTRYPOINT ["python", "producer.py"]
