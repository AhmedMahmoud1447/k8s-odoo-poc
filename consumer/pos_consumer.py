import json
import logging
import os
import time

import pika
import psycopg2

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def connect_to_database():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "postgres-service"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.getenv("DB_NAME", "odoo_master"),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        connect_timeout=5,
    )


def connect_to_rabbitmq():
    credentials = pika.PlainCredentials(
        os.environ["RABBITMQ_USER"],
        os.environ["RABBITMQ_PASSWORD"],
    )
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.getenv("RABBITMQ_HOST", "rabbitmq-service"),
            port=int(os.getenv("RABBITMQ_PORT", "5672")),
            credentials=credentials,
            heartbeat=60,
            blocked_connection_timeout=30,
            connection_attempts=3,
            retry_delay=2,
            socket_timeout=5,
        )
    )


def ensure_schema(database):
    with database:
        with database.cursor() as cursor:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS pos_order_events (
                    pos_reference TEXT PRIMARY KEY,
                    amount_total NUMERIC,
                    order_data JSONB NOT NULL,
                    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )


def handle_message(database, channel, method, properties, body):
    try:
        event = json.loads(body)
        if not isinstance(event, dict):
            raise ValueError("Message must be a JSON object")
        reference = event.get("pos_reference")
        order_data = event.get("data")
        if not isinstance(reference, str) or not reference.strip():
            raise ValueError("Message has no POS order reference")
        if not isinstance(order_data, dict):
            raise ValueError("Message has no POS order data object")

        with database:
            with database.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO pos_order_events
                        (pos_reference, amount_total, order_data)
                    VALUES (%s, %s, %s::jsonb)
                    ON CONFLICT (pos_reference) DO NOTHING
                    """,
                    (
                        reference,
                        event.get("amount_total"),
                        json.dumps(order_data),
                    ),
                )
        channel.basic_ack(delivery_tag=method.delivery_tag)
        logger.info("Stored POS order %s", reference)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError):
        logger.exception("Rejecting invalid POS order message")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    except Exception:
        logger.exception("Database write failed; requeueing POS order")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def main():
    while True:
        database = None
        rabbit_connection = None
        try:
            database = connect_to_database()
            ensure_schema(database)
            rabbit_connection = connect_to_rabbitmq()
            channel = rabbit_connection.channel()
            channel.exchange_declare(
                exchange="pos_exchange",
                exchange_type="direct",
                durable=True,
            )
            channel.exchange_declare(
                exchange="pos_dead_letter_exchange",
                exchange_type="direct",
                durable=True,
            )
            channel.queue_declare(
                queue="pos_dead_letter_queue",
                durable=True,
            )
            channel.queue_bind(
                exchange="pos_dead_letter_exchange",
                queue="pos_dead_letter_queue",
                routing_key="pos.order.invalid",
            )
            channel.queue_declare(
                queue="pos_queue",
                durable=True,
                arguments={
                    "x-dead-letter-exchange": "pos_dead_letter_exchange",
                    "x-dead-letter-routing-key": "pos.order.invalid",
                },
            )
            channel.queue_bind(
                exchange="pos_exchange",
                queue="pos_queue",
                routing_key="pos.order.created",
            )
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(
                queue="pos_queue",
                on_message_callback=lambda ch, method, properties, body: (
                    handle_message(database, ch, method, properties, body)
                ),
            )
            logger.info("Waiting for POS orders on pos_queue")
            channel.start_consuming()
        except Exception:
            logger.exception("POS consumer connection failed; retrying")
            time.sleep(5)
        finally:
            if rabbit_connection and rabbit_connection.is_open:
                rabbit_connection.close()
            if database and not database.closed:
                database.close()


if __name__ == "__main__":
    main()
