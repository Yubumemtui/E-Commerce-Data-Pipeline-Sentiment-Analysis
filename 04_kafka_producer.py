import json
import time
import pandas as pd
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
)

df = pd.read_csv("data/raw/reviews.csv").dropna(subset=["content"]).sort_values("created_at")

for _, row in df.tail(1000).iterrows():
    msg = {
        "review_id": int(row["id"]),
        "product_id": int(row["product_id"]),
        "rating": int(row["rating"]),
        "text": f"{row['title']} {row['content']}",
        "created_at": int(row["created_at"])
    }
    producer.send("tiki-reviews", value=msg)
    print(f"Sent review {msg['review_id']} | product_id: {msg['product_id']}")
    time.sleep(0.2)