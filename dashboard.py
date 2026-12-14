import time
import sqlite3
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Real-Time Social Media Trend Radar", layout="wide")
st.title("📊 Real-Time Social Media Trending Hashtags")

conn = sqlite3.connect('trends.db', check_same_thread=False)

placeholder = st.empty()

while True:
    with placeholder.container():
        posts_df = pd.read_sql_query("SELECT * FROM posts ORDER BY id DESC", conn)
        tags_df = pd.read_sql_query("SELECT * FROM hashtags ORDER BY count DESC", conn)

        total_posts = len(posts_df)
        total_tags = tags_df['count'].sum() if not tags_df.empty else 0
        top_topic = tags_df.iloc[0]['tag'] if not tags_df.empty else "N/A"

        col1, col2, col3 = st.columns(3)
        col1.metric("Total Posts Received", total_posts)
        col2.metric("Total Hashtags Identified", int(total_tags))
        col3.metric("Most Popular Topic", top_topic)

        st.divider()

        left_col, right_col = st.columns([1.2, 1])

        with left_col:
            st.subheader("🔥 Top 5 Trending Hashtags")
            if not tags_df.empty:
                top_5 = tags_df.head(5)
                st.bar_chart(top_5.set_index('tag')['count'])
                st.dataframe(top_5, use_container_width=True, hide_index=True)

        with right_col:
            st.subheader("💬 Live Incoming Posts")
            if not posts_df.empty:
                st.dataframe(posts_df[['timestamp', 'user', 'text']].head(8), 
                             use_container_width=True, hide_index=True)

    time.sleep(2)
