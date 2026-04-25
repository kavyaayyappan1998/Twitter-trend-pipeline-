from datetime import datetime, timedelta
import json
import os
import re
import requests
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator

# ---------------------------
# Config
# ---------------------------
PROJECT_ID = "twitter-trend-project-494001"
DATASET_NAME = "twitter_trends"
TABLE_NAME = "tweets"
HASHTAG_TABLE = "hashtag_counts"
BUCKET_NAME = "twitter-trend-bucket-2026-kavya"
RAW_CSV_PATH = "/opt/airflow/dags/twitter_data.csv"
PROCESSED_CSV_PATH = "/opt/airflow/dags/twitter_dataset_processed.csv"
CSV_FILE_NAME = "twitter_dataset_processed.csv"
GCP_CONN_ID = "google_cloud_default"

SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL")

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

STOPWORDS = {
    "this", "that", "with", "from", "have", "your", "they", "will", "just",
    "about", "there", "their", "would", "could", "should", "what", "when",
    "where", "which", "tweet", "https", "them", "then", "than", "been",
    "into", "while", "were", "some", "more", "only", "also", "because",
    "after", "before", "over", "under", "again", "very", "here", "such",
    "these", "those", "said", "says", "make", "made", "much", "many",
    "still", "being", "each", "same", "than", "onto", "upon", "like",
    "want", "need", "does", "dont", "did", "done"
}

# ---------------------------
# Slack helper
# ---------------------------
def send_slack_notification(message, webhook_url):
    if not webhook_url:
        print("Slack webhook not configured. Skipping notification.")
        return

    payload = {"text": message}
    response = requests.post(
        webhook_url,
        data=json.dumps(payload),
        headers={"Content-Type": "application/json"},
        timeout=10,
    )
    response.raise_for_status()


# ---------------------------
# Hashtag helpers
# ---------------------------
def extract_real_hashtags(text):
    if not isinstance(text, str):
        return []
    return re.findall(r"#\w+", text.lower())


def generate_fallback_hashtags(text, max_tags=3):
    """
    If the text has no real hashtags, generate pseudo-hashtags from
    the first few meaningful keywords so downstream analysis has data.
    """
    if not isinstance(text, str):
        return []

    words = re.findall(r"\b[a-zA-Z0-9]{4,}\b", text.lower())
    filtered = []
    seen = set()

    for word in words:
        if word in STOPWORDS:
            continue
        if word.isdigit():
            continue
        if word not in seen:
            filtered.append(f"#{word}")
            seen.add(word)
        if len(filtered) >= max_tags:
            break

    return filtered


def build_hashtags(text):
    real_tags = extract_real_hashtags(text)
    if real_tags:
        return real_tags
    return generate_fallback_hashtags(text)


# ---------------------------
# CSV cleaning helper
# ---------------------------
def prepare_csv_for_bigquery(input_path, output_path):
    """
    Reads the raw twitter CSV, maps source columns to the expected schema,
    derives favorite_count from Likes, derives hashtags and hashtag_count,
    fixes types, drops unusable rows, and writes a clean CSV for BigQuery loading.
    """
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input CSV not found: {input_path}")

    df = pd.read_csv(input_path)
    df.columns = [str(c).strip() for c in df.columns]

    rename_map = {
        "Tweet_ID": "tweet_id",
        "Username": "user_name",
        "Text": "text",
        "Retweets": "retweet_count",
        "Timestamp": "created_at",
        "Likes": "favorite_count",
    }
    df = df.rename(columns=rename_map)

    required_columns = [
        "tweet_id",
        "created_at",
        "text",
        "user_name",
        "retweet_count",
    ]
    missing = [col for col in required_columns if col not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns in input CSV: {missing}")

    if "favorite_count" not in df.columns:
        df["favorite_count"] = 0

    df = df[
        [
            "tweet_id",
            "created_at",
            "text",
            "user_name",
            "retweet_count",
            "favorite_count",
        ]
    ].copy()

    # Clean string columns
    df["tweet_id"] = df["tweet_id"].fillna("").astype(str).str.strip()
    df["text"] = df["text"].fillna("").astype(str)
    df["user_name"] = df["user_name"].fillna("").astype(str).str.strip()

    # Parse timestamp safely
    df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce", utc=True)

    # Numeric cleanup
    df["retweet_count"] = pd.to_numeric(df["retweet_count"], errors="coerce").fillna(0).astype(int)
    df["favorite_count"] = pd.to_numeric(df["favorite_count"], errors="coerce").fillna(0).astype(int)

    # Replace accidental "nan" strings
    df["text"] = df["text"].replace("nan", "")
    df["user_name"] = df["user_name"].replace("nan", "")

    # Derive hashtags and hashtag_count
    df["hashtags_list"] = df["text"].apply(build_hashtags)
    df["hashtag_count"] = df["hashtags_list"].apply(len)
    df["hashtags"] = df["hashtags_list"].apply(lambda tags: ",".join(tags))

    # Drop unusable rows
    df = df.dropna(subset=["created_at"])
    df = df[df["tweet_id"] != ""]
    df = df[df["user_name"] != ""]

    # Remove duplicates
    df = df.drop_duplicates(subset=["tweet_id"])

    # Final column order
    df = df[
        [
            "tweet_id",
            "created_at",
            "text",
            "user_name",
            "retweet_count",
            "favorite_count",
            "hashtags",
            "hashtag_count",
        ]
    ]

    # Write clean CSV
    df.to_csv(output_path, index=False)

    print(f"Cleaned CSV written to {output_path}")
    print(f"Final row count: {len(df)}")
    print(f"Final columns: {df.columns.tolist()}")


# ---------------------------
# DAG
# ---------------------------
with DAG(
    dag_id="twitter_trend_pipeline",
    default_args=default_args,
    description="Twitter trend analysis pipeline using local CSV, GCS, BigQuery, Slack, and Kibana",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["twitter", "bigquery", "gcs", "kibana"],
) as dag:

    create_dataset = BigQueryInsertJobOperator(
        task_id="create_dataset",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": f"""
                CREATE SCHEMA IF NOT EXISTS `{PROJECT_ID}.{DATASET_NAME}`
                OPTIONS(location="US")
                """,
                "useLegacySql": False,
            }
        },
        location="US",
    )

    create_tweets_table = BigQueryInsertJobOperator(
        task_id="create_tweets_table",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": f"""
                CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET_NAME}.{TABLE_NAME}` (
                  tweet_id STRING,
                  created_at TIMESTAMP,
                  text STRING,
                  user_name STRING,
                  retweet_count INT64,
                  favorite_count INT64,
                  hashtags STRING,
                  hashtag_count INT64
                )
                PARTITION BY DATE(created_at)
                CLUSTER BY user_name
                """,
                "useLegacySql": False,
            }
        },
        location="US",
    )

    prepare_csv = PythonOperator(
        task_id="prepare_csv",
        python_callable=prepare_csv_for_bigquery,
        op_kwargs={
            "input_path": RAW_CSV_PATH,
            "output_path": PROCESSED_CSV_PATH,
        },
    )

    upload_csv_to_gcs = LocalFilesystemToGCSOperator(
        task_id="upload_csv_to_gcs",
        src=PROCESSED_CSV_PATH,
        dst=CSV_FILE_NAME,
        bucket=BUCKET_NAME,
        gcp_conn_id=GCP_CONN_ID,
        mime_type="text/csv",
    )

    load_csv_to_bigquery = BigQueryInsertJobOperator(
        task_id="load_csv_to_bigquery",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "load": {
                "sourceUris": [f"gs://{BUCKET_NAME}/{CSV_FILE_NAME}"],
                "destinationTable": {
                    "projectId": PROJECT_ID,
                    "datasetId": DATASET_NAME,
                    "tableId": TABLE_NAME,
                },
                "sourceFormat": "CSV",
                "skipLeadingRows": 1,
                "writeDisposition": "WRITE_TRUNCATE",
                "schema": {
                    "fields": [
                        {"name": "tweet_id", "type": "STRING", "mode": "NULLABLE"},
                        {"name": "created_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
                        {"name": "text", "type": "STRING", "mode": "NULLABLE"},
                        {"name": "user_name", "type": "STRING", "mode": "NULLABLE"},
                        {"name": "retweet_count", "type": "INTEGER", "mode": "NULLABLE"},
                        {"name": "favorite_count", "type": "INTEGER", "mode": "NULLABLE"},
                        {"name": "hashtags", "type": "STRING", "mode": "NULLABLE"},
                        {"name": "hashtag_count", "type": "INTEGER", "mode": "NULLABLE"},
                    ]
                },
                "autodetect": False,
                "allowQuotedNewlines": True,
                "allowJaggedRows": False,
                "ignoreUnknownValues": False,
                "maxBadRecords": 0,
            }
        },
        location="US",
    )

    create_hashtag_table = BigInsertJobOperator(
        task_id="create_hashtag_table",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": f"""
                CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET_NAME}.{HASHTAG_TABLE}` (
                  hashtag STRING,
                  count INT64,
                  tweet_date DATE,
                  run_timestamp TIMESTAMP
                )
                PARTITION BY tweet_date
                CLUSTER BY hashtag
                """,
                "useLegacySql": False,
            }
        },
        location="US",
    )

    analyze_hashtags = BigQueryInsertJobOperator(
        task_id="analyze_hashtags",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": f"""
                DELETE FROM `{PROJECT_ID}.{DATASET_NAME}.{HASHTAG_TABLE}`
                WHERE tweet_date IN (
                  SELECT DISTINCT DATE(created_at)
                  FROM `{PROJECT_ID}.{DATASET_NAME}.{TABLE_NAME}`
                  WHERE hashtags IS NOT NULL
                );

                INSERT INTO `{PROJECT_ID}.{DATASET_NAME}.{HASHTAG_TABLE}`
                WITH base AS (
                  SELECT
                    DATE(created_at) AS tweet_date,
                    SPLIT(hashtags, ',') AS tags
                  FROM `{PROJECT_ID}.{DATASET_NAME}.{TABLE_NAME}`
                  WHERE hashtags IS NOT NULL
                    AND hashtags != ''
                ),
                flat AS (
                  SELECT
                    tweet_date,
                    tag AS hashtag
                  FROM base, UNNEST(tags) AS tag
                  WHERE tag IS NOT NULL
                    AND tag != ''
                ),
                counted AS (
                  SELECT
                    hashtag,
                    tweet_date,
                    COUNT(*) AS count,
                    ROW_NUMBER() OVER (
                      PARTITION BY tweet_date
                      ORDER BY COUNT(*) DESC, hashtag
                    ) AS rank
                  FROM flat
                  GROUP BY hashtag, tweet_date
                )
                SELECT
                  hashtag,
                  count,
                  tweet_date,
                  CURRENT_TIMESTAMP() AS run_timestamp
                FROM counted
                WHERE rank <= 20;
                """,
                "useLegacySql": False,
            }
        },
        location="US",
    )

    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=send_slack_notification,
        op_kwargs={
            "message": "Twitter pipeline SUCCESS: CSV cleaned, uploaded to GCS, loaded into BigQuery, and hashtag analysis completed.",
            "webhook_url": SLACK_WEBHOOK_URL,
        },
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    notify_failure = PythonOperator(
        task_id="notify_failure",
        python_callable=send_slack_notification,
        op_kwargs={
            "message": "Twitter pipeline FAILED: Check Airflow task logs.",
            "webhook_url": "SLACK_WEBHOOK_URL_PLACEHOLDER",
        },
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    create_dataset >> create_tweets_table >> prepare_csv >> upload_csv_to_gcs >> load_csv_to_bigquery >> create_hashtag_table >> analyze_hashtags >> notify_success

    [
        create_dataset,
        create_tweets_table,
        prepare_csv,
        upload_csv_to_gcs,
        load_csv_to_bigquery,
        create_hashtag_table,
        analyze_hashtags,
    ] >> notify_failure