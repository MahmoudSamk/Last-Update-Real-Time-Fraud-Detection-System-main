FROM apache/spark:3.4.4-python3

USER root
WORKDIR /app

COPY kafka_service/requirements.txt /app/requirements.txt

RUN python3 -m pip install --no-cache-dir -r /app/requirements.txt

COPY scripts/predict_fraud_service.py /app/predict_fraud_service.py

CMD ["/opt/spark/bin/spark-submit", "/app/predict_fraud_service.py"]
