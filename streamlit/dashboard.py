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


import streamlit as st
import pandas as pd
import plotly.express as px
from io import BytesIO
from pathlib import Path
import sys
from prefect import flow, task

_parent_dir = Path(__file__).resolve().parent.parent
if str(_parent_dir) not in sys.path:
    sys.path.insert(0, str(_parent_dir))

from flows.config import BUCKET_GOLD, get_minio_client

def load_data() -> dict[str, pd.DataFrame]:
    minio_client = get_minio_client()
    if not minio_client.bucket_exists(BUCKET_GOLD):
        minio_client.make_bucket(BUCKET_GOLD)
        print(f"Created bucket: {BUCKET_GOLD}")
    
    file_names = [
        'total_ca.csv',
        'ca_per_year.csv',
        'most_sold_products.csv',
        'top_customers.csv',
        'top_selling_countries.csv',
        'new_clients_per_year.csv',
        'new_clients_per_month.csv'
    ]
    
    data = {}
    for file_name in file_names:
        try:
            response = minio_client.get_object(BUCKET_GOLD, file_name)
            data[file_name.replace('.csv', '')] = pd.read_csv(BytesIO(response.read()))
            response.close()
            response.release_conn()
        except Exception as e:
            print(f"Error loading {file_name}: {e}")
    
    return data



def render_streamlit():
    data = load_data()
    
    st.title("📊 Data Dashboard")
    
    if 'total_ca' in data:
        total_ca = data['total_ca'].iloc[0]['total_ca']
        st.header("💰 Total CA")
        col1, col2, col3 = st.columns(3)
        with col2:
            st.metric(label="Total CA", value=f"${total_ca:,.2f}")
    
    if 'ca_per_year' in data:
        st.header("📈 CA Per Year")
        df = data['ca_per_year'].copy()
        df['year'] = df['year'].astype(int)
        fig = px.line(df, x='year', y='total_amount', 
                     title='Revenue Trend Over Years',
                     markers=True)
        fig.update_xaxes(type='category', title='Year')
        fig.update_yaxes(title='Total Amount ($)')
        fig.update_traces(line_color='#1f77b4', line_width=3)
        st.plotly_chart(fig, use_container_width=True)
    
    if 'most_sold_products' in data:
        st.header("🏆 Most Sold Products")
        df = data['most_sold_products'].head(10)
        fig = px.bar(df, y='product', x='total_quantity', 
                    title='Top 10 Products by Quantity',
                    orientation='h',
                    color='total_quantity',
                    color_continuous_scale='Blues')
        fig.update_layout(yaxis={'categoryorder':'total ascending'})
        fig.update_xaxes(title='Total Quantity Sold')
        fig.update_yaxes(title='Product')
        st.plotly_chart(fig, use_container_width=True)
    
    if 'top_customers' in data:
        st.header("👥 Top Customers")
        df = data['top_customers'].head(10)
        st.dataframe(df, use_container_width=True, hide_index=True)
    
    if 'top_selling_countries' in data:
        st.header("🌍 Top Selling Countries")
        df = data['top_selling_countries'].head(10)
        fig = px.pie(df, values='total_amount', names='country',
                    title='Revenue Distribution by Country')
        fig.update_traces(textposition='inside', textinfo='percent+label')
        st.plotly_chart(fig, use_container_width=True)
    
    if 'new_clients_per_year' in data:
        st.header("📊 New Clients Per Year")
        df = data['new_clients_per_year'].copy()
        df['year'] = df['year'].astype(int)
        fig = px.area(df, x='year', y='new_clients',
                     title='New Customer Acquisition Trend')
        fig.update_xaxes(type='category', title='Year')
        fig.update_yaxes(title='Number of New Clients')
        st.plotly_chart(fig, use_container_width=True)
    
    if 'new_clients_per_month' in data:
        st.header("📅 New Clients Per Month")
        df = data['new_clients_per_month'].copy()
        
        df['month_num'] = df['month'].astype(str).str[-2:].astype(int)
        
        month_names = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 
                    'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
        df['month_name'] = df['month_num'].apply(lambda x: month_names[x-1] if 1 <= x <= 12 else str(x))
        
        fig = px.bar(df, x='month_name', y='new_clients',
                    title='Monthly New Customer Registrations',
                    color='new_clients',
                    color_continuous_scale='Viridis')
        fig.update_xaxes(title='Month')
        fig.update_yaxes(title='Number of New Clients')
        st.plotly_chart(fig, use_container_width=True)



if __name__ == "__main__":
    render_streamlit()


