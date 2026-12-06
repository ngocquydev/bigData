"""Giả lập luồng sự kiện đặt phòng real-time và đẩy vào Kafka (chạy trên Windows).

Chạy:  python streaming/kafka_producer.py [--rate 2] [--surge tokyo]
  --rate   số sự kiện / giây (mặc định 2)
  --surge  thành phố bị "sốt phòng" (tỷ lệ đặt ~95%) để demo giá tăng
"""

import argparse
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument("--bootstrap", default="localhost:29092")
parser.add_argument("--topic", default="booking_events")
parser.add_argument("--rate", type=float, default=2.0)
parser.add_argument("--surge", default=None, help="bangkok | london | singapore | tokyo")
args = parser.parse_args()

producer = KafkaProducer(
    bootstrap_servers=[args.bootstrap],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

cities = ["bangkok", "london", "singapore", "tokyo"]
room_types = ["Entire home/apt", "Private room", "Hotel room", "Shared room"]
room_weights = [0.55, 0.35, 0.06, 0.04]  # gần với phân bố thực tế của Inside Airbnb

# Xác suất 1 sự kiện là "đặt phòng thành công" (còn lại là xem/huỷ)
base_booking_prob = {"bangkok": 0.45, "london": 0.75, "singapore": 0.45, "tokyo": 0.75}

print(f"===> BAT DAU PHAT LUONG SU KIEN DAT PHONG VAO KAFKA {args.bootstrap} / {args.topic}")
if args.surge:
    print(f"===> CHE DO SOT PHONG: {args.surge.upper()}")

sent = 0
try:
    while True:
        city = random.choice(cities)
        room_type = random.choices(room_types, weights=room_weights, k=1)[0]
        p = 0.95 if city == args.surge else base_booking_prob[city]
        event = {
            "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f"),
            "city": city,
            "room_type": room_type,
            "is_booking": 1 if random.random() < p else 0,
            "is_weekend": random.choice([0, 1]),
        }
        producer.send(args.topic, key=city, value=event)
        sent += 1
        print(f"[SENT #{sent}] {event}")
        time.sleep(1.0 / args.rate)
except KeyboardInterrupt:
    print("Da dung Kafka Producer.")
finally:
    producer.flush()
    producer.close()

