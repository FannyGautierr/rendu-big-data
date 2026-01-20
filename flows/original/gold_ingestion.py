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

from config import BUCKET_SILVER,BUCKET_BRONZE,BUCKET_GOLD, BUCKET_SOURCES, get_minio_client

def get_total_ca(df: pd.DataFrame) -> float:
    total = df['amount'].sum()
    return total

def get_ca_per_year(df: pd.DataFrame) -> pd.DataFrame:
    df['year'] = pd.to_datetime(df['date_purchase']).dt.year
    ca_per_year = df.groupby('year')['amount'].sum().reset_index()
    ca_per_year.columns = ['year', 'total_amount']
    return ca_per_year

def get_most_selled_products(df: pd.DataFrame) -> pd.DataFrame:
    most_sold = df.groupby('product')['quantity'].sum().reset_index()
    most_sold = most_sold.sort_values('quantity', ascending=False)
    most_sold.columns = ['product', 'total_quantity']
    return most_sold

def get_top_customers(purchases_df: pd.DataFrame, clients_df: pd.DataFrame, top_n: int = 10) -> pd.DataFrame:
    top_customers = purchases_df.groupby('id_client')['amount'].sum().reset_index()
    top_customers = top_customers.sort_values('amount', ascending=False).head(top_n)
    top_customers = top_customers.merge(clients_df, left_on='id_client', right_on='id_client', how='left')
    top_customers = top_customers[['id_client', 'name', 'email', 'country', 'amount']]
    top_customers.columns = ['id_client', 'name', 'email', 'country', 'total_spent']
    
    return top_customers

def get_top_selling_countries(df: pd.DataFrame, clients_df: pd.DataFrame) -> pd.DataFrame:
    df = df.merge(clients_df, left_on='id_client', right_on='id_client', how='left')
    top_countries = df.groupby('country')['amount'].sum().reset_index()
    top_countries = top_countries.sort_values('amount', ascending=False)
    top_countries.columns = ['country', 'total_amount']
    return top_countries

def new_clients_per_year(df: pd.DataFrame) -> pd.DataFrame:
    df['year'] = pd.to_datetime(df['date_inscription']).dt.year
    new_clients = df.groupby('year')['id_client'].nunique().reset_index()
    new_clients.columns = ['year', 'new_clients']
    return new_clients

def new_clients_per_month(df: pd.DataFrame) -> pd.DataFrame:
    df['month'] = pd.to_datetime(df['date_inscription']).dt.to_period('M').astype(str)
    new_clients = df.groupby('month')['id_client'].nunique().reset_index()
    new_clients.columns = ['month', 'new_clients']
    return new_clients


@flow(name="Gold Ingestion Flow", log_prints=True)
def gold_ingestion_flow() -> None:
    minio_client = get_minio_client()
    if not minio_client.bucket_exists(BUCKET_GOLD):
        minio_client.make_bucket(BUCKET_GOLD)
        print(f"Created bucket: {BUCKET_GOLD}")
    
    response = minio_client.get_object(BUCKET_SILVER, 'purchases_pandas.csv')
    purchases_df = pd.read_csv(BytesIO(response.read()))
    response.close()
    response.release_conn()
    
    clients_response = minio_client.get_object(BUCKET_SILVER, "clients_pandas.csv")
    clients_df = pd.read_csv(BytesIO(clients_response.read()))
    clients_response.close()
    clients_response.release_conn()
    
    total_ca = get_total_ca(purchases_df)
    ca_per_year_df = get_ca_per_year(purchases_df)
    most_selled_products_df = get_most_selled_products(purchases_df)
    top_customers_df = get_top_customers(purchases_df, clients_df)
    top_selling_countries_df = get_top_selling_countries(purchases_df, clients_df)
    new_clients_year_df = new_clients_per_year(clients_df)
    new_clients_month_df = new_clients_per_month(clients_df)
    
    metrics = {
        'total_ca_pandas.csv': pd.DataFrame([{'total_ca': total_ca}]),
        'ca_per_year_pandas.csv': ca_per_year_df,
        'most_sold_products_pandas.csv': most_selled_products_df,
        'top_customers_pandas.csv': top_customers_df,
        'top_selling_countries_pandas.csv': top_selling_countries_df,
        'new_clients_per_year_pandas.csv': new_clients_year_df,
        'new_clients_per_month_pandas.csv': new_clients_month_df
    }
    
    for filename, df in metrics.items():
        buffer = BytesIO()
        df.to_csv(buffer, index=False)
        data = buffer.getvalue()
        
        minio_client.put_object(
            BUCKET_GOLD,
            filename,
            BytesIO(data),
            length=len(data),
        )
        print(f"Saved {filename} to {BUCKET_GOLD}")
    
    print("Gold layer processing completed.")

if __name__ == "__main__":
    gold_ingestion_flow()