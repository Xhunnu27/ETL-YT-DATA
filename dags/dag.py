from __future__ import annotations
import pendulum
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.models.baseoperator import chain
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import json
import pandas as pd

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
YOUTUBE_API_KEY = "AIzaSyDb4IgqA8gUwaWZ2BZ7_-GxWSYbEUW6b4M"
REGION_CODE = "US"
POSTGRES_CONN_ID = "postgres_default"
TABLE_NAME = "youtube_trending_videos"

# -----------------------------------------------------------------------------
# DAG Definition
# -----------------------------------------------------------------------------
with DAG(
    dag_id="youtube_trending_etl_pipeline",
    schedule=timedelta(days=1),
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["youtube", "etl", "data_engineering"],
) as dag:

    @task(task_id="extract_trending_videos")
    def extract_data():
        url = "https://www.googleapis.com/youtube/v3/videos"
        params = {
            "part": "snippet,statistics",
            "chart": "mostPopular",
            "regionCode": REGION_CODE,
            "maxResults": 10,
            "key": YOUTUBE_API_KEY
        }
        response = requests.get(url, params=params)
        response.raise_for_status()
        raw_data = response.json()

        file_path = f"/tmp/youtube_trending_raw_{datetime.now().strftime('%Y%m%d%H%M%S')}.json"
        with open(file_path, "w") as f:
            json.dump(raw_data, f, indent=4)
        return file_path

    @task(task_id="validate_and_transform_data")
    def transform_data(raw_data_path):
        with open(raw_data_path, "r") as f:
            raw_data = json.load(f)

        extraction_timestamp = datetime.now().isoformat()  # SAFE for XCom
        records = []
        for item in raw_data.get("items", []):
            snippet = item.get("snippet", {})
            stats = item.get("statistics", {})
            records.append({
                "video_id": item.get("id"),
                "title": snippet.get("title", ""),
                "channel_title": snippet.get("channelTitle", ""),
                "publish_date": snippet.get("publishedAt"),
                "views": int(stats.get("viewCount", 0)),
                "likes": int(stats.get("likeCount", 0)),
                "extraction_date": extraction_timestamp,
            })

        df = pd.DataFrame(records)
        df["publish_date"] = pd.to_datetime(df["publish_date"], errors="coerce").astype(str)
        return df.to_dict("records")  # SAFE for XCom

    @task(task_id="create_table_if_not_exists")
    def create_table():
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        sql = f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            video_id VARCHAR(15) NOT NULL,
            title VARCHAR(255) NOT NULL,
            channel_title VARCHAR(100) NOT NULL,
            publish_date TIMESTAMP,
            views BIGINT,
            likes BIGINT,
            extraction_date TIMESTAMP NOT NULL,
            PRIMARY KEY (video_id, extraction_date)
        );
        """
        hook.run(sql)
        return TABLE_NAME

    @task(task_id="load_to_postgres")
    def load_data(transformed_records, table_name):
        if not transformed_records:
            return
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        target_fields = list(transformed_records[0].keys())
        rows_to_insert = [list(rec.values()) for rec in transformed_records]
        hook.insert_rows(table=table_name, rows=rows_to_insert, target_fields=target_fields)

    # -------------------------------------------------------------------------
    # DAG Flow
    # -------------------------------------------------------------------------
    raw_path = extract_data()
    transformed = transform_data(raw_path)
    table = create_table()
    load_data(transformed, table)
