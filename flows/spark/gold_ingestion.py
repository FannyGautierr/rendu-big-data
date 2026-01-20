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
from pyspark.sql.functions import (
    col, sum as spark_sum, year, month, to_date, 
    count, countDistinct, desc, date_format
)


from config import BUCKET_SILVER,BUCKET_GOLD, get_minio_client, config_spark

def get_total_ca(df: DataFrame) -> float:
    total_ca = df.agg(spark_sum('amount').alias('total')).collect()[0]['total']
    return float(total_ca) if total_ca else 0.0

def get_ca_per_year(df: DataFrame) -> DataFrame:
    ca_per_year = (
        df.withColumn('year', year(to_date(col('date_purchase'))))
        .groupBy('year')
        .agg(spark_sum('amount').alias('total_amount'))
        .orderBy('year')
    )
    return ca_per_year

def get_most_selled_products(df: DataFrame) -> DataFrame:
    most_sold = (
        df.groupBy('product')
        .agg(spark_sum('amount').alias('total_amount'))
        .orderBy(desc('total_amount'))
    )
    return most_sold

def get_top_customers(purchases_df: DataFrame, clients_df: DataFrame, top_n: int = 10) -> DataFrame:
    top_customers = (
        purchases_df.groupBy('id_client')
        .agg(spark_sum('amount').alias('total_spent'))
        .orderBy(desc('total_spent'))
        .limit(top_n)
        .join(clients_df, on='id_client', how='left')
        .select('id_client', 'name', 'email', 'country', 'total_spent')
    )
    return top_customers

def get_top_selling_countries(df: DataFrame, clients_df: DataFrame) -> DataFrame:
    top_countries = (
        df.join(clients_df, on='id_client', how='left')
        .groupBy('country')
        .agg(spark_sum('amount').alias('total_amount'))
        .orderBy(desc('total_amount'))
    )
    return top_countries

def new_clients_per_year(df: DataFrame) -> DataFrame:
    new_clients_per_year = (
        df.withColumn('year', year(to_date(col('date_inscription'))))
        .groupBy('year')
        .agg(countDistinct('id_client').alias('new_clients'))
        .orderBy('year')
    )
    return new_clients_per_year

def new_clients_per_month(df: DataFrame) -> DataFrame:
    new_clients = (
        df.withColumn('month', date_format(to_date(col('date_inscription')), 'yyyy-MM'))
        .groupBy('month')
        .agg(countDistinct('id_client').alias('new_clients'))
        .orderBy('month')
    )
    return new_clients

@flow(name="Gold Ingestion Flow Spark", log_prints=True)
def gold_ingestion_flow() -> None:
    spark = config_spark("GoldIngestion")

    minio_client = get_minio_client()
    if not minio_client.bucket_exists(BUCKET_GOLD):
        minio_client.make_bucket(BUCKET_GOLD)
        print(f"Created bucket: {BUCKET_GOLD}")
    
    purchases_path = f"s3a://{BUCKET_SILVER}/purchases.parquet"
    clients_path = f"s3a://{BUCKET_SILVER}/clients.parquet"
    
    try:
        df_purchases = spark.read.parquet(
            purchases_path,
            header=True,
            inferSchema=True
        )
        
        df_clients = spark.read.parquet(
            clients_path,
            header=True,
            inferSchema=True
        )
        
        total_ca = get_total_ca(df_purchases)
        ca_per_year_df = get_ca_per_year(df_purchases)
        most_selled_products_df = get_most_selled_products(df_purchases)
        top_customers_df = get_top_customers(df_purchases, df_clients)
        top_selling_countries_df = get_top_selling_countries(df_purchases, df_clients)
        new_clients_year_df = new_clients_per_year(df_clients)
        new_clients_month_df = new_clients_per_month(df_clients)
        
        total_ca_df = spark.createDataFrame([{'total_ca': total_ca}])
        total_ca_df.write.mode('overwrite').parquet(f"s3a://{BUCKET_GOLD}/total_ca.parquet")
        
        ca_per_year_df.write.mode('overwrite').parquet(f"s3a://{BUCKET_GOLD}/ca_per_year.parquet")
        most_selled_products_df.write.mode('overwrite').parquet(f"s3a://{BUCKET_GOLD}/most_sold_products.parquet")
        top_customers_df.write.mode('overwrite').parquet(f"s3a://{BUCKET_GOLD}/top_customers.parquet")
        top_selling_countries_df.write.mode('overwrite').parquet(f"s3a://{BUCKET_GOLD}/top_selling_countries.parquet")
        new_clients_year_df.write.mode('overwrite').parquet(f"s3a://{BUCKET_GOLD}/new_clients_per_year.parquet")
        new_clients_month_df.write.mode('overwrite').parquet(f"s3a://{BUCKET_GOLD}/new_clients_per_month.parquet")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    gold_ingestion_flow()