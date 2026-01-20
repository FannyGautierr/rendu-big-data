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
# 'python-dotenv',
# 'pyspark==3.5.0',
# 'pymongo',
# ]
# ///

import os
from pathlib import Path
from io import BytesIO
from dotenv import load_dotenv
from minio import Minio
from config import configure_mongo, get_minio_client, BUCKET_GOLD, config_spark
import pandas as pd
import datetime
import traceback
from pymongo import MongoClient

from prefect import flow, task
from pyspark.sql import SparkSession
from prefect.cache_policies import NONE as NO_CACHE
load_dotenv()

def get_mongo_client():
    mongo_endpoint = os.getenv("MONGO_ENDPOINT", "localhost:27017")
    mongo_user = os.getenv("MONGO_USER")
    mongo_password = os.getenv("MONGO_PASSWORD")
    
    if mongo_user and mongo_password:
        connection_string = f"mongodb://{mongo_user}:{mongo_password}@{mongo_endpoint}/"
    else:
        connection_string = f"mongodb://{mongo_endpoint}/"
    
    return MongoClient(connection_string)


@task(cache_policy=NO_CACHE)
def load_parquet_from_gold_spark(spark: SparkSession, filename: str) -> pd.DataFrame:
    try:
        parquet_path = f"s3a://{BUCKET_GOLD}/{filename}"

        df_spark = spark.read.parquet(parquet_path)
        df_pandas = df_spark.toPandas()

        return df_pandas
        
    except Exception as e:
        traceback.print_exc()
        return pd.DataFrame()


@task(cache_policy=NO_CACHE)
def insert_to_mongo(df: pd.DataFrame, collection_name: str) -> dict:
    if df.empty:
        return {"inserted": 0, "collection": collection_name}
    
    
    mongo_client = get_mongo_client()
    db_name = os.getenv("MONGO_DB_NAME", "analytics")
    db = mongo_client[db_name]
    collection = db[collection_name]
    
    records = df.to_dict('records')
    
    for record in records:
        record['_inserted_at'] = datetime.datetime.now()
        record['_source'] = 'gold_bucket'
    
    deleted_count = collection.delete_many({}).deleted_count
    
    result = collection.insert_many(records)
    inserted_count = len(result.inserted_ids)
    
    mongo_client.close()
    
    return {
        "collection": collection_name,
        "inserted": inserted_count,
        "deleted": deleted_count
    }


@task(cache_policy=NO_CACHE)
def mongo_ingestion_flow():
    spark = config_spark("MongoDBIngestion")
    
    try:
        files_to_ingest = [
            ('total_ca.parquet', 'total_ca'),
            ('ca_per_year.parquet', 'ca_per_year'),
            ('most_sold_products.parquet', 'most_sold_products'),
            ('top_customers.parquet', 'top_customers'),
            ('top_selling_countries.parquet', 'top_selling_countries'),
            ('new_clients_per_year.parquet', 'new_clients_per_year'),
            ('new_clients_per_month.parquet', 'new_clients_per_month'),
        ]
        
        results = []
        total_inserted = 0
        
        for filename, collection_name in files_to_ingest:
            df = load_parquet_from_gold_spark(spark, filename)            
            result = insert_to_mongo(df, collection_name)
            results.append(result)
            total_inserted += result['inserted']

        return {
            "status": "completed",
            "total_records": total_inserted,
            "collections": results,
            "timestamp": datetime.datetime.now().isoformat()
        }
    
    finally:
        spark.stop()


if __name__ == "__main__":
    result = mongo_ingestion_flow()