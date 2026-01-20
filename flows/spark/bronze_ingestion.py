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
# 'pyspark',
# ]
# ///


from io import BytesIO
from pathlib import Path

from pyspark.sql.functions import col, sum, avg, to_date
from prefect import flow, task

from config import BUCKET_BRONZE, BUCKET_SOURCES, get_minio_client


def upload_csv_to_sources(file_path: str, object_name: str) -> str:
    minio_client = get_minio_client()
    if not minio_client.bucket_exists(BUCKET_SOURCES):
        minio_client.make_bucket(BUCKET_SOURCES)
        print(f"Created bucket: {BUCKET_SOURCES}")
        
    bucket_name = BUCKET_SOURCES

    minio_client.fput_object(
        bucket_name,
        object_name,
        file_path,
    )
    print(f"Uploaded {file_path} to {bucket_name} bucket as {object_name}.")
    
    return object_name


def copy_to_bronze_layer(object_name: str) -> str:
    minio_client = get_minio_client()
    source_bucket = BUCKET_SOURCES
    bronze_bucket = BUCKET_BRONZE

    if not minio_client.bucket_exists(bronze_bucket):
        minio_client.make_bucket(bronze_bucket)
        print(f"Created bucket: {bronze_bucket}")

    response = minio_client.get_object(source_bucket, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    
    minio_client.put_object(
        bronze_bucket,
        object_name,
        BytesIO(data),
        length=len(data),
    )
    print(f"Copied {object_name} from {source_bucket} to {bronze_bucket} bucket.")
    
    return object_name

@flow(name="Bronze Ingestion Flow Spark")
def bronze_ingestion_flow(data_dir: str = "./data/sources") -> dict:
    clients_file_path = Path(data_dir) / "clients.csv"
    purchases_file_path = Path(data_dir) / "purchases.csv"
    
    clients_object_name = upload_csv_to_sources(
        file_path=str(clients_file_path),
        object_name="clients.csv"
    )
    
    purchases_object_name = upload_csv_to_sources(
        file_path=str(purchases_file_path),
        object_name="purchases.csv"
    )
    
    copy_to_bronze_layer(clients_object_name)
    
    copy_to_bronze_layer(purchases_object_name)
        
if __name__ == "__main__":
    bronze_ingestion_flow()