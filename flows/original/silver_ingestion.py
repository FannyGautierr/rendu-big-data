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


from io import BytesIO
from pathlib import Path
import pandas as pd
from io import BytesIO
from prefect import flow, task

from config import BUCKET_SILVER,BUCKET_BRONZE, BUCKET_SOURCES, get_minio_client


def check_na_values(data: bytes) -> bytes:
    df = pd.read_csv(BytesIO(data))
    na_exists = df.isnull().values.any()
    if na_exists:
        df = df.dropna()
    else:
        print("No NA values found in the dataset.")
    buffer = BytesIO()
    df.to_csv(buffer, index=False)
    return buffer.getvalue()

def standardize_date(data: bytes) -> bytes:
    df = pd.read_csv(BytesIO(data))
    if 'date' in df.columns:
        df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')
        
    buffer = BytesIO()
    df.to_csv(buffer, index=False)
    return buffer.getvalue()

def deduplicate_records(data: bytes) -> bytes:
    df = pd.read_csv(BytesIO(data))
    df = df.drop_duplicates()
    
    buffer = BytesIO()
    df.to_csv(buffer, index=False)
    return buffer.getvalue()

def normalize_data_types(data: bytes) -> bytes:
    df = pd.read_csv(BytesIO(data))
    for col in df.select_dtypes(include=['float64']).columns:
        df[col] = df[col].astype('float32')
    for col in df.select_dtypes(include=['int64']).columns:
        df[col] = df[col].astype('int32')
        
    buffer = BytesIO()
    df.to_csv(buffer, index=False)
    return buffer.getvalue()

@flow(name="Silver Ingestion Flow")
def silver_ingestion_flow(object_name: str) -> str:
    minio_client = get_minio_client()
    if not minio_client.bucket_exists(BUCKET_SILVER):
        minio_client.make_bucket(BUCKET_SILVER)
        print(f"Created bucket: {BUCKET_SILVER}")
    
    response = minio_client.get_object(BUCKET_BRONZE, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    
   
    data = check_na_values(data)
    data = standardize_date(data)
    data = deduplicate_records(data)
    data = normalize_data_types(data)
    

    response = minio_client.put_object(
        BUCKET_SILVER,
        object_name,
        BytesIO(data),
        length=len(data),
    )
    
    print(f"Data processing for {object_name} completed and stored in {BUCKET_SILVER}.")
    return object_name
    
    
if __name__ == "__main__":
    object_name = 'clients_pandas.csv'
    silver_ingestion_flow(object_name)
    
    object_name = 'purchases_pandas.csv'
    silver_ingestion_flow(object_name)
    