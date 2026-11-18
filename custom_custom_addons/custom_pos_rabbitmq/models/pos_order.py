import json
import logging
import os

import pika

from odoo import _, api, models
from odoo.exceptions import UserError

_logger = logging.getLogger(__name__)


class PosOrder(models.Model):
    _inherit = "pos.order"

    @api.model
    def create_from_ui(self, orders, draft=False):
        order_ids = super().create_from_ui(orders, draft=draft)
        if draft or not orders:
            return order_ids

        connection = None
        try:
            credentials = pika.PlainCredentials(
                os.environ["RABBITMQ_USER"],
                os.environ["RABBITMQ_PASSWORD"],
            )
            parameters = pika.ConnectionParameters(
                host=os.getenv("RABBITMQ_HOST", "rabbitmq-service"),
                port=int(os.getenv("RABBITMQ_PORT", "5672")),
                credentials=credentials,
                heartbeat=60,
                blocked_connection_timeout=30,
                connection_attempts=3,
                retry_delay=2,
                socket_timeout=5,
            )
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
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
            channel.confirm_delivery()

            for order in orders:
                order_data = order.get("data", order)
                if not isinstance(order_data, dict):
                    raise ValueError("POS order payload must be an object")

                reference = (
                    order_data.get("pos_reference")
                    or order_data.get("name")
                    or order_data.get("uid")
                )
                if not reference:
                    raise ValueError("POS order payload has no reference")

                payload = {
                    "pos_reference": str(reference),
                    "amount_total": order_data.get("amount_total"),
                    "data": order_data,
                }
                channel.basic_publish(
                    exchange="pos_exchange",
                    routing_key="pos.order.created",
                    body=json.dumps(payload, separators=(",", ":")),
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                        message_id=str(reference),
                    ),
                    mandatory=True,
                )
                _logger.info(
                    "[RABBITMQ] Confirmed POS order %s",
                    reference,
                )
        except Exception as error:
            _logger.exception("[RABBITMQ] Failed to publish POS order")
            raise UserError(
                _(
                    "The POS order could not be sent to RabbitMQ. "
                    "Check the RabbitMQ connection and retry."
                )
            ) from error
        finally:
            if connection and connection.is_open:
                connection.close()

        return order_ids
