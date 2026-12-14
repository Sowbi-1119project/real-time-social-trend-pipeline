import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

users = ["Anu", "Bala", "Devi", "Arun", "Priya", "Ravi", "Karthik", "Meera"]
templates = [
    "Learning data engineering with #Python and #Kafka",
    "Building real-time pipelines using #Kafka #Streaming",
    "AI models are getting crazy fast! #AI #MachineLearning",
    "Just started my #Python project today #Coding",
    "Automating workflows with #Airflow and #Python",
    "Big data processing is fun #BigData #DataEngineering",
    "Debugging my #Java code all night #Coding"
]

print("Starting Social Media Post Generator...")

while True:
    post = {
        "user": random.choice(users),
        "text": random.choice(templates),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }
    producer.send('social_posts', value=post)
    print(f"Sent: {post['user']} -> {post['text']}")
    time.sleep(2)
