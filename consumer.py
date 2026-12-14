import json
import re
import sqlite3
from kafka import KafkaConsumer

conn = sqlite3.connect('trends.db', check_same_thread=False)
cursor = conn.cursor()

cursor.execute('''
    CREATE TABLE IF NOT EXISTS posts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user TEXT,
        text TEXT,
        timestamp TEXT
    )
''')

cursor.execute('''
    CREATE TABLE IF NOT EXISTS hashtags (
        tag TEXT PRIMARY KEY,
        count INTEGER
    )
''')
conn.commit()

consumer = KafkaConsumer(
    'social_posts',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening for incoming posts...")

for message in consumer:
    post = message.value
    cursor.execute("INSERT INTO posts (user, text, timestamp) VALUES (?, ?, ?)",
                   (post['user'], post['text'], post['timestamp']))
    
    tags = re.findall(r"#\w+", post['text'])
    for tag in tags:
        tag_clean = tag.capitalize()
        cursor.execute('''
            INSERT INTO hashtags (tag, count) VALUES (?, 1)
            ON CONFLICT(tag) DO UPDATE SET count = count + 1
        ''', (tag_clean,))
        
    conn.commit()
    print(f"Processed post from {post['user']} | Tags found: {tags}")
