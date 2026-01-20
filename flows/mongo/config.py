#!/usr/bin/env python3

# /// script
# dependencies = [
# 'prefect',
# 'minio',
# 'pandas',
# 'pyarrow',
# 'faker',
# 'streamlit',
# 'plotly',
# 'python-dotenv'
# ]
# ///

import os
from  pathlib import Path

from dotenv import load_dotenv
from minio import Minio
from pyspark.sql import SparkSession
import time

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_SPARK_ENDPOINT = os.getenv("MINIO_SPARK_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_SECURE = os.getenv("MINIO_SECURE", "False").lower() == "true"

SQLITE_DB_PATH = os.getenv("SQLITE_DB_PATH", "./data/database/analytics.db")

PREFECT_API_URL = os.getenv("PREFECT_API_URL", "http://localhost:4200/api")

BUCKET_SOURCES = "sources"
BUCKET_BRONZE = "bronze"
BUCKET_SILVER = "silver"
BUCKET_GOLD = "gold"


def config_spark(app_name: str) -> SparkSession:
    env_keys_to_remove = [k for k in os.environ.keys() if 'HADOOP' in k]
    for key in env_keys_to_remove:
        del os.environ[key]
        
        
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_SPARK_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(MINIO_SECURE).lower())
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.timeout", "200000")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "50000")
        .config("spark.hadoop.fs.s3a.socket.send.buffer", "8192")
        .config("spark.hadoop.fs.s3a.socket.recv.buffer", "8192")
        .config("spark.hadoop.fs.s3a.threads.max", "10")
        .config("spark.hadoop.fs.s3a.connection.maximum", "15")
        .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
        .config("spark.hadoop.fs.s3a.retry.limit", "3")
        .getOrCreate()
    )
    
    
    return spark

def get_minio_client() -> Minio:
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )

def configure_prefect() -> None:
    os.environ["PREFECT_API_URL"] = PREFECT_API_URL
   
def configure_mongo() -> None:
    os.environ["MONGO_ENDPOINT"] = os.getenv("MONGO_ENDPOINT", "localhost:27017")
    os.environ["MONGO_DB_NAME"] = os.getenv("MONGO_DB_NAME", "analytics")
    os.environ["MONGO_USER"] = os.getenv("MONGO_USER", "admin")
    os.environ["MONGO_PASSWORD"] = os.getenv("MONGO_PASSWORD", "adminpassword")
    
    
if __name__ == "__main__":
    minio_client = get_minio_client()
    print(minio_client.list_buckets())
    configure_prefect()
    print(f"Connected to MinIO at {MINIO_ENDPOINT}, secure={MINIO_SECURE}")
    configure_mongo()