import json
import pika
import psycopg2

# 1. إعدادات الاتصال بـ RabbitMQ (عبر الـ Port-forward)
rabbit_connection = pika.BlockingConnection(
    pika.ConnectionParameters(host='localhost', port=5672)
)
channel = rabbit_connection.channel()
channel.queue_declare(queue='pos_orders_queue')

# 2. محاكاة فرع POS يرسل فاتورة جديدة
order_data = {
    'branch_id': 'Cairo_Branch_01',
    'order_id': 'POS/2026/00089',
    'total_amount': 1250.00,
    'items': [{'product': 'Coffee', 'qty': 2}, {'product': 'Sandwich', 'qty': 1}],
}

# إرسال الفاتورة لـ RabbitMQ
channel.basic_publish(
    exchange='',
    routing_key='pos_orders_queue',
    body=json.dumps(order_data),
    properties=pika.BasicProperties(
        delivery_mode=2
    ),  # make message persistent
)
print(f' [x] Sent POS Order from Branch: {order_data["order_id"]}')
rabbit_connection.close()