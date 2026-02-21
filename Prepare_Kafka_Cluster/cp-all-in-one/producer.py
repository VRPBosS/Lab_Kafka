from kafka import KafkaProducer
import json

# เชื่อมต่อ Kafka และตั้งค่าให้แปลงข้อมูลเป็น JSON (Byte) อัตโนมัติก่อนส่ง
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# ข้อมูลจำลองที่ต้องการส่ง
customer_data = {"customer_id":1,"customer_name":"cus_a"}

# ส่งข้อมูลเข้า Topic 'customer-landing'
producer.send('customer-landing', value=customer_data)
producer.flush()

print(f"🚀 ส่งข้อมูลสำเร็จ: {customer_data}")