FROM odoo-rabbitmq:17.0

WORKDIR /app
COPY pos_consumer.py .

ENTRYPOINT ["python3", "-u", "/app/pos_consumer.py"]
