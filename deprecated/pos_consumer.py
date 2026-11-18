import json
import pika
import psycopg2

# 1. الاتصال بقاعدة البيانات المركزية PostgreSQL
# (لو فاتح بورت فورورد للبوستبريس على جهازك على 5432)
db_conn = psycopg2.connect(
    dbname="odoo_master",
    user="odoo",
    password="odoo123",
    host="localhost",
    port=5432,
)
cursor = db_conn.cursor()


# 2. دالة المعالجة اللي بتشتغل أول ما رسالة توصل للـ Queue
def callback(ch, method, properties, body):
  order = json.loads(body)
  print(f" [x] Received Order from Queue: {order['order_id']}")

  try:
    # هنا بنسجل الفاتورة في الداتابيز (مثال تخزين تجريبي في جدول الـ POS)
    # تقدر تنفذ استعلام INSERT حقيقي هنا
    cursor.execute(
        """
            INSERT INTO ir_property (name, value, res_id, company_id, fields_id) 
            VALUES (%s, %s, 1, 1, 1) ON CONFLICT DO NOTHING;
        """,
        (order["order_id"], str(order["total_amount"])),
    )
    db_conn.commit()
    print(f" [✔] Order {order['order_id']} saved to Database successfully!")

    # تأكيد استلام الرسالة لـ RabbitMQ عشان يحذفها من الكي
    ch.basic_ack(delivery_tag=method.delivery_tag)

  except Exception as e:
    print(f" [!] Error saving to DB: {e}")


# 3. الاتصال بـ RabbitMQ والبدء في الاستماع
rabbit_connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672)
)
channel = rabbit_connection.channel()
channel.queue_declare(queue="pos_orders_queue")

# منع إرسال أكتر من رسالة للـ Consumer لحد ما يخلص معالجة الحالية
channel.basic_qos(prefetch_count=1)
channel.basic_consume(
    queue="pos_orders_queue", on_message_callback=callback
)

print(" [*] Waiting for POS orders. To exit press CTRL+C")
channel.start_consuming()