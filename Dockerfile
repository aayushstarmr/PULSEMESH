FROM python:3.12-slim

WORKDIR /app
COPY pulsemesh/ ./pulsemesh/
COPY web/ ./web/
COPY run_cluster.py .

EXPOSE 4222 8000 8080 8081 8082 8083

CMD ["python3", "run_cluster.py", "--host", "0.0.0.0"]
