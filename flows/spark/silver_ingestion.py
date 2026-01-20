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
# ]
# ///


from io import BytesIO
from pathlib import Path
import pandas as pd
from io import BytesIO
from prefect import flow, task
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, sum, avg, to_date


from config import BUCKET_SILVER,BUCKET_BRONZE, BUCKET_SOURCES, get_minio_client, config_spark


def check_na_values(df: DataFrame) -> DataFrame:    
    total_rows = df.count()
    df_clean = df.dropna()
    clean_rows = df_clean.count()
    
    if total_rows > clean_rows:
        print(f"Found {total_rows - clean_rows} rows with NA values, dropping them...")
        return df_clean
    else:
        print("No NA values found in the dataset.")
        return df

def standardize_date(df: DataFrame) -> DataFrame:
    if 'date' in df.columns:
        df = df.withColumn('date', to_date(col('date'), 'yyyy-MM-dd'))
        
    return df

def deduplicate_records(df: DataFrame) -> DataFrame:
    initial_count = df.count()
    df = df.dropDuplicates()
    final_count = df.count()
    
    if initial_count > final_count:
        print(f"Removed {initial_count - final_count} duplicate rows")
    
    return df

def normalize_data_types_spark(df: DataFrame) -> DataFrame:
    """Normalize data types to save memory"""
    for column in df.columns:
        dtype = df.schema[column].dataType.typeName()
        
        if dtype == 'double':
            df = df.withColumn(column, col(column).cast('float'))
        
        if dtype == 'long':
            df = df.withColumn(column, col(column).cast('int'))
    
    return df

@flow(name="Silver Ingestion Flow Spark")
def silver_ingestion_flow(object_name: str) -> str:
    
    spark = config_spark("SilverIngestion")

    minio_client = get_minio_client()
    
    if not minio_client.bucket_exists(BUCKET_SILVER):
        minio_client.make_bucket(BUCKET_SILVER)
        print(f"Created bucket: {BUCKET_SILVER}")
    
    
    
    response = minio_client.get_object(BUCKET_BRONZE, object_name)
    data = response.read()
    response.close()
    response.release_conn()

    try:
        lines = data.decode('utf-8').splitlines()

        df = spark.read.csv(
            spark.sparkContext.parallelize(lines),
            header=True,
            inferSchema=True
        )
        
        df = check_na_values(df)
        df = standardize_date(df)
        df = deduplicate_records(df)
        df = normalize_data_types_spark(df)
        
        
        output_path = f"s3a://{BUCKET_SILVER}/{object_name.replace('.csv', '.parquet')}"
        df.write.mode('overwrite').parquet(output_path)
        
        print(f"Data processing for {object_name} completed and stored in {BUCKET_SILVER}.")
        
    finally:
        spark.stop()
    
    print(f"Data processing for {object_name} completed and stored in {BUCKET_SILVER}.")
    return object_name
    
    
if __name__ == "__main__":
    object_name = 'clients.csv'
    silver_ingestion_flow(object_name)
    
    object_name = 'purchases.csv'
    silver_ingestion_flow(object_name)
    