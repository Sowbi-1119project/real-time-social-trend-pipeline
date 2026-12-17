# 📊 Real-Time Social Media Trending Hashtags Pipeline

An end-to-end **Data Engineering** project that captures, processes, stores, and visualizes trending social media hashtags in real time using **Apache Kafka**, **Python**, **SQLite**, **Apache Airflow**, and **Streamlit**.

---

## 🎯 Problem Statement
On social media platforms like X (Twitter) and Instagram, thousands of posts are generated every second. Waiting hours for traditional batch reports is too slow to spot emerging discussions. This project demonstrates how to build a **hybrid data pipeline** that:
1. Streams and processes live social media posts in **real time** to surface trending hashtags immediately.
2. Automates scheduled **batch data quality checks** and summary reporting in the background.

---

## 🏗️ System Architecture & Data Flow

    [producer.py] ──(JSON Events)──► [Apache Kafka: social_posts]
                                             │
                                      (Real-Time Pull)
                                             ▼
                                       [consumer.py]
                               (Regex Extraction & Upsert)
                                             │
                                             ▼
                                   [SQLite: trends.db]
                                     ├── posts table
                                     └── hashtags table
                                       │           │
                        ┌──────────────┘           └──────────────┐
                        ▼ (Polls every 2s)                        ▼ (Runs every 5 mins)
            [Streamlit Dashboard]                      [Apache Airflow DAG]
            (http://localhost:8501)                    (http://localhost:8080)
            • Live KPIs & Bar Chart                    • data_quality_check
            • Incoming Post Feed                       • generate_trend_summary

### How Each Stage Works
1. **Data Generation (`producer.py`):** Simulates live social media activity by generating JSON posts (containing `user`, `text` with hashtags like `#Python`, `#Kafka`, `#AI`, and `timestamp`) every 2 seconds.
2. **Message Streaming (`Apache Kafka` + `ZooKeeper`):** Acts as a distributed, fault-tolerant message broker. Events are published to the `social_posts` topic, decoupling data producers from consumers so no messages are dropped.
3. **Stream Processing (`consumer.py`):** Continuously reads messages from Kafka, extracts hashtags using regular expressions (`#\w+`), normalizes capitalization (so `#python` and `#Python` count together), and updates the database immediately.
4. **Storage (`trends.db` - SQLite):** Stores raw posts and maintains cumulative hashtag counts using atomic SQL upsert logic (`ON CONFLICT DO UPDATE`).
5. **Live Visualization (`dashboard.py` - Streamlit):** Auto-refreshes every 2 seconds to display live metrics, a Top 5 Trending Hashtags bar chart, and a real-time feed of incoming posts.
6. **Workflow Orchestration (`trend_dag.py` - Apache Airflow):** Runs a scheduled DAG (`social_media_trend_automation`) every 5 minutes to validate data quality and export a summary text report (`trend_summary_report.txt`).

---

## 💡 Key Concept for Students: Why Both Kafka and Airflow?
* **Apache Kafka** is for **real-time event streaming** — it moves data continuously the millisecond a post is created.
* **Apache Airflow** is for **scheduled batch orchestration** — it runs dependent tasks on a timer (every 5 minutes) to verify data integrity and generate periodic reports.

---

## 📁 Project Structure

| File | Role |
| :--- | :--- |
| `producer.py` | Generates simulated social media posts and publishes them to Kafka |
| `consumer.py` | Consumes Kafka events, extracts hashtags, and updates SQLite |
| `dashboard.py` | Interactive Streamlit web dashboard for real-time visualization |
| `trend_dag.py` | Apache Airflow DAG for scheduled data quality checks and reporting |
| `requirements.txt` | Python dependencies required to run the pipeline |
| `trends.db` | Local SQLite database (auto-created when `consumer.py` starts) |

---

## 🗄️ Database Schema (`trends.db`)
* **`posts` Table:** Stores every incoming post (`id`, `user`, `text`, `timestamp`).
* **`hashtags` Table:** Stores unique hashtags and their live counts (`tag` PRIMARY KEY, `count`).

---

## 🚀 How to Run Locally (Ubuntu / WSL)

1. **Start ZooKeeper (Tab 1):**
   `cd ~/kafka_2.13-3.9.2 && bin/zookeeper-server-start.sh config/zookeeper.properties`
2. **Start Kafka Broker (Tab 2):**
   `cd ~/kafka_2.13-3.9.2 && bin/kafka-server-start.sh config/server.properties`
3. **Start Stream Consumer (Tab 3):**
   `cd ~/social_trend_project && source venv/bin/activate && python consumer.py`
4. **Start Data Producer (Tab 4):**
   `cd ~/social_trend_project && source venv/bin/activate && python producer.py`
5. **Launch Streamlit Dashboard (Tab 5 — `http://localhost:8501`):**
   `cd ~/social_trend_project && source venv/bin/activate && streamlit run dashboard.py`
6. **Launch Apache Airflow (Tab 6 — `http://localhost:8080`):**
   `cd ~/social_trend_project && source venv/bin/activate && export AIRFLOW_HOME=~/social_trend_project/airflow_home && airflow standalone`
