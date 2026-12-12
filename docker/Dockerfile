# Syntax:
#   docker build -f docker/Dockerfile -t consumer_docker_image:test .
#   docker run --rm consumer_docker_image:local ls -R /app

# Docker environment
FROM python:3.11-slim
WORKDIR /app

# Install system packages
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc && rm -rf /var/lib/apt/lists/*

# Install requirements at Docker
COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Import files
# Config (IPs Kafka)
COPY config/broker_servers.txt ./config/broker_servers.txt
# Python Scripts
COPY src/consumer_multi_model.py ./src/consumer.py
COPY src/lib_common.py ./src/lib_common.py
# Trained Model Pipelines
COPY data/fraud_model_?.joblib ./data/

# Run consumer at Docker
# option -u: logs are visible in Cloud Run
CMD ["python", "-u", "src/consumer.py"]