from kafka import KafkaConsumer
import csv
import json

consumer = KafkaConsumer('customer-transform',
                         group_id='lab-group',
                         bootstrap_servers=['localhost:9092'])

# 1. เปิดไฟล์เปลี่ยนเป็น .csv
with open('customer.csv', 'w', encoding='utf-8', newline='') as f:
    writer = csv.writer(f)
    
    # 2. เขียนหัวตาราง (Header) ให้สอดคล้องกับข้อมูลที่จะรับมา
    writer.writerow(['customer_id', 'customer_name', 'last_update'])
    
    print("🎧 Consumer กำลังรอรับข้อมูลเพื่อเขียนลง CSV...")
    
    for message in consumer:
        # ถอดรหัส Byte กลับเป็น String
        decoded_string = message.value.decode("utf-8")
        print("📥 ดึงข้อมูลจาก Kafka: " + decoded_string)
        
        try:
            # 3. แปลง String (รูปแบบ JSON) ให้เป็น Dictionary ของ Python
            data = json.loads(decoded_string)
            
            # 4. ดึงค่าแต่ละคีย์ มาเรียงใส่ List เพื่อให้เขียนลง CSV ทีละคอลัมน์
            writer.writerow([
                data['customer_id'], 
                data['customer_name'], 
                data.get('last_update', '') # ใช้ .get() เผื่อบางเคสไม่มีคีย์นี้จะได้ไม่ Error
            ])
            
            # ดันข้อมูลลงไฟล์ทันที
            f.flush()
            print("✅ บันทึกลง CSV สำเร็จ!\n")
            
        except json.JSONDecodeError:
            print("❌ ข้อมูลที่ส่งมาไม่ใช่รูปแบบ JSON")