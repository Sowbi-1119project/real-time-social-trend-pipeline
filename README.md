# Real-Time Social Media Trending Hashtags Pipeline

An end-to-end real-time data engineering pipeline built using **Apache Kafka**, **Python**, **SQLite**, **Apache Airflow**, and **Streamlit**.

## Architecture
1. **Data Generation & Streaming (`producer.py` + Kafka):** Simulates live social media posts and streams them to a Kafka topic (`social_posts`).
2. **Stream Processing (`consumer.py` + SQLite):** Consumes incoming posts in real time, extracts hashtags, and updates counts in `trends.db`.
3. **Workflow Automation (`trend_dag.py` + Airflow):** Runs scheduled data quality checks and generates periodic top-5 trending hashtag reports.
4. **Live Dashboard (`dashboard.py` + Streamlit):** Displays real-time metrics, top trending bar charts, and live incoming posts.
