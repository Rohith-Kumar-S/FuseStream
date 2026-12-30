FROM python:3.14.11-slim-bookworm

WORKDIR /pollers

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY . .

# Each Compose service runs one poller: python bikes.py, mbta.py or weather.py
CMD ["python", "-m", "pytest", "-q"]
