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
# 'httpx',
# ]
# ///


import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from io import BytesIO
from pathlib import Path
import sys
import httpx
from datetime import datetime, timedelta
import time

from config import BUCKET_GOLD, get_minio_client, config_spark, PREFECT_API_URL

# Add Flask API URL
FLASK_API_URL = "http://localhost:5001"  # Updated to match API port
   
_parent_dir = Path(__file__).resolve().parent.parent
if str(_parent_dir) not in sys.path:
    sys.path.insert(0, str(_parent_dir))

from config import BUCKET_GOLD, get_minio_client, config_spark

@st.cache_data(ttl=60)
def get_flow_performance():
    """Fetch flow run times from Prefect API"""
    try:
        client = httpx.Client(base_url=PREFECT_API_URL.replace('/api', ''))
        
        response = client.post(
            '/api/flow_runs/filter',
            json={
                'limit': 100,
                'sort': 'START_TIME_DESC'
            }
        )
        
        if response.status_code != 200:
            return pd.DataFrame()
        
        runs = response.json()
        flow_cache = {}
        data = []
        for run in runs:
            if run.get('start_time') and run.get('end_time'):
                start = datetime.fromisoformat(run['start_time'].replace('Z', '+00:00'))
                end = datetime.fromisoformat(run['end_time'].replace('Z', '+00:00'))
                duration = (end - start).total_seconds()
                
                flow_id = run.get('flow_id')
                if flow_id not in flow_cache:
                    try:
                        flow_response = client.get(f'/api/flows/{flow_id}')
                        if flow_response.status_code == 200:
                            flow_cache[flow_id] = flow_response.json().get('name', 'Unknown')
                        else:
                            flow_cache[flow_id] = 'Unknown'
                    except:
                        flow_cache[flow_id] = 'Unknown'
                
                flow_name = flow_cache[flow_id]
                
                method = 'Spark' if 'Spark' in flow_name else 'Pandas'
                
                clean_name = flow_name.replace(' Flow Spark', '').replace(' Flow', '').replace(' (Spark)', '').replace(' (Pandas)', '')
                
                data.append({
                    'flow': clean_name,
                    'method': method,
                    'duration': duration,
                    'timestamp': start,
                    'status': run.get('state_type', 'UNKNOWN')
                })
        return pd.DataFrame(data)
        
    except Exception as e:
        st.sidebar.error(f"Error fetching performance data: {e}")
        return pd.DataFrame()


def render_performance_tab():
    """Render simple performance comparison"""
    st.header("⚡ Performance Comparison")
    
    df = get_flow_performance()
    
    if df.empty:
        st.warning("No flow run data available. Run some flows first!")
        return
    
    summary = df.groupby(['flow', 'method'])['duration'].agg(['mean', 'min', 'max', 'count']).reset_index()
    
    pivot = summary.pivot(index='flow', columns='method', values='mean').reset_index()
    
    if 'Pandas' in pivot.columns and 'Spark' in pivot.columns:
        pivot['Speedup'] = (pivot['Pandas'] / pivot['Spark']).round(2)
        pivot['Winner'] = pivot.apply(
            lambda row: '🐼 Pandas' if row['Pandas'] < row['Spark'] else '🚀 Spark',
            axis=1
        )
    
    # Display table
    st.dataframe(
        pivot.style.format({
            'Pandas': '{:.3f}s',
            'Spark': '{:.3f}s',
            'Speedup': '{:.2f}x'
        }),
        use_container_width=True
    )
    
    # Bar chart
    if not summary.empty:
        fig = px.bar(
            summary,
            x='flow',
            y='mean',
            color='method',
            barmode='group',
            title='Average Execution Time by Flow',
            labels={'mean': 'Duration (seconds)', 'flow': 'Flow'},
            color_discrete_map={'Pandas': '#1f77b4', 'Spark': '#e85d04'}
        )
        st.plotly_chart(fig, use_container_width=True)
    
    st.subheader("Recent Flow Runs")
    recent = df.sort_values('timestamp', ascending=False).head(20)
    st.dataframe(
        recent[['flow', 'method', 'duration', 'timestamp']].style.format({
            'duration': '{:.3f}s',
            'timestamp': lambda x: x.strftime('%Y-%m-%d %H:%M:%S')
        }),
        use_container_width=True
    )



@st.cache_data(ttl=60)
def load_data_from_api() -> tuple[dict[str, pd.DataFrame], float]:
    """Load all data from Flask API and measure time"""
    start_time = time.time()
    
    endpoints = {
        'total_ca': '/total_ca',
        'ca_per_year': '/ca_per_year',
        'most_sold_products': '/most_sold_products',
        'top_customers': '/top_customers',
        'top_selling_countries': '/top_selling_countries',
        'new_clients_per_year': '/new_clients_per_year',
        'new_clients_per_month': '/new_clients_per_month'
    }
    
    data = {}
    try:
        client = httpx.Client(base_url=FLASK_API_URL, timeout=30.0)
        
        for key, endpoint in endpoints.items():
            try:
                response = client.get(endpoint)
                if response.status_code == 200:
                    data[key] = pd.DataFrame(response.json())
                    st.sidebar.success(f"✓ Loaded {key} from API")
                else:
                    st.sidebar.warning(f"⚠ API error for {key}: {response.status_code}")
            except Exception as e:
                st.sidebar.warning(f"⚠ Error fetching {key} from API: {e}")
        
        client.close()
    except Exception as e:
        st.sidebar.error(f"Error connecting to Flask API: {e}")
    
    load_time = time.time() - start_time
    return data, load_time

@st.cache_data
def load_data() -> tuple[dict[str, pd.DataFrame], float]:
    """Load all parquet files from gold bucket and measure time"""
    start_time = time.time()
    
    spark = config_spark("StreamlitDashboard")
    
    minio_client = get_minio_client()
    if not minio_client.bucket_exists(BUCKET_GOLD):
        st.error(f"Bucket {BUCKET_GOLD} does not exist. Run gold_ingestion first.")
        return {}, 0
    
    file_names = [
        'total_ca.parquet',
        'ca_per_year.parquet',
        'most_sold_products.parquet',
        'top_customers.parquet',
        'top_selling_countries.parquet',
        'new_clients_per_year.parquet',
        'new_clients_per_month.parquet'
    ]
    
    data = {}
    try:
        for file_name in file_names:
            try:
                parquet_path = f"s3a://{BUCKET_GOLD}/{file_name}"
                df_spark = spark.read.parquet(parquet_path)
                data[file_name.replace('.parquet', '')] = df_spark.toPandas()
                st.sidebar.success(f"✓ Loaded {file_name}")
            except Exception as e:
                st.sidebar.warning(f"⚠ Error loading {file_name}: {e}")
    finally:
        spark.stop()
    
    load_time = time.time() - start_time
    return data, load_time

def render_analytics_charts(data: dict[str, pd.DataFrame], source: str):
    """Render analytics charts from data (reusable for both Parquet and API)"""
    st.title(f"📊 Business Analytics Dashboard ({source})")
    
    if not data:
        st.error(f"No data available from {source}.")
        return
    
    if 'total_ca' in data:
        total_ca = data['total_ca'].iloc[0]['total_ca']
        st.header("💰 Total Revenue")
        col1, col2, col3 = st.columns(3)
        with col2:
            st.metric(label="Total CA", value=f"${total_ca:,.2f}")
    
    if 'ca_per_year' in data:
        st.header("📈 Revenue Per Year")
        df = data['ca_per_year'].copy()
        df['year'] = df['year'].astype(int)
        fig = px.line(df, x='year', y='total_amount', 
                    title='Revenue Trend Over Years',
                    markers=True)
        fig.update_xaxes(type='category', title='Year')
        fig.update_yaxes(title='Total Amount ($)')
        fig.update_traces(line_color='#1f77b4', line_width=3)
        st.plotly_chart(fig, use_container_width=True, key=f"ca_per_year_{source}")
    
    if 'most_sold_products' in data:
        st.header("🏆 Top Selling Products")
        df = data['most_sold_products'].head(10)
        fig = px.bar(df, y='product', x='total_amount', 
                    title='Top 10 Products by Revenue',
                    orientation='h',
                    color='total_amount',
                    color_continuous_scale='Blues')
        fig.update_layout(yaxis={'categoryorder':'total ascending'})
        fig.update_xaxes(title='Total Revenue ($)')
        fig.update_yaxes(title='Product')
        st.plotly_chart(fig, use_container_width=True, key=f"most_sold_products_{source}")
    
    if 'top_customers' in data:
        st.header("👥 Top Customers")
        df = data['top_customers'].head(10)
        df_display = df.copy()
        df_display['total_spent'] = df_display['total_spent'].apply(lambda x: f"${x:,.2f}")
        st.dataframe(df_display, use_container_width=True, hide_index=True)
    
    if 'top_selling_countries' in data:
        st.header("🌍 Top Selling Countries")
        df = data['top_selling_countries'].head(10)
        fig = px.pie(df, values='total_amount', names='country',
                    title='Revenue Distribution by Country')
        fig.update_traces(textposition='inside', textinfo='percent+label')
        st.plotly_chart(fig, use_container_width=True, key=f"top_selling_countries_{source}")
    
    if 'new_clients_per_year' in data:
        st.header("📊 New Clients Per Year")
        df = data['new_clients_per_year'].copy()
        df['year'] = df['year'].astype(int)
        fig = px.area(df, x='year', y='new_clients',
                    title='New Customer Acquisition Trend')
        fig.update_xaxes(type='category', title='Year')
        fig.update_yaxes(title='Number of New Clients')
        st.plotly_chart(fig, use_container_width=True, key=f"new_clients_per_year_{source}")
    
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
        st.plotly_chart(fig, use_container_width=True, key=f"new_clients_per_month_{source}")

def render_data_source_comparison(parquet_time: float, api_time: float):
    """Render comparison between Parquet and API load times"""
    st.header("⚡ Data Source Performance Comparison")
    
    col1, col2, col3 = st.columns(3)
    
    with col1:
        st.metric(
            label="📦 Parquet Load Time",
            value=f"{parquet_time:.3f}s"
        )
    
    with col2:
        st.metric(
            label="🌐 API Load Time",
            value=f"{api_time:.3f}s"
        )
    
    with col3:
        speedup = api_time / parquet_time if parquet_time > 0 else 0
        winner = "Parquet" if parquet_time < api_time else "API"
        st.metric(
            label="🏆 Winner",
            value=winner,
            delta=f"{abs(speedup):.2f}x {'faster' if speedup > 1 else 'slower'}"
        )
    
    # Bar chart comparison
    comparison_df = pd.DataFrame({
        'Source': ['Parquet', 'API'],
        'Load Time (s)': [parquet_time, api_time]
    })
    
    fig = px.bar(
        comparison_df,
        x='Source',
        y='Load Time (s)',
        title='Load Time Comparison',
        color='Source',
        color_discrete_map={'Parquet': '#2ecc71', 'API': '#3498db'}
    )
    fig.update_layout(showlegend=False)
    st.plotly_chart(fig, use_container_width=True, key="data_source_comparison")

def render_streamlit():
    st.set_page_config(page_title="Business Analytics Dashboard", layout="wide")
    tab1, tab2, tab3, tab4 = st.tabs(["📦 Analytics (Parquet)", "🌐 Analytics (API)", "⚖️ Data Source Comparison", "⚡ Flow Performance"])
    
    with tab1:
        data, parquet_time = load_data()
        render_analytics_charts(data, "Parquet")
        st.session_state['parquet_time'] = parquet_time
    
    with tab2:
        data_api, api_time = load_data_from_api()
        render_analytics_charts(data_api, "Flask API")
        st.session_state['api_time'] = api_time
    
    with tab3:
        parquet_time = st.session_state.get('parquet_time', 0)
        api_time = st.session_state.get('api_time', 0)
        
        if parquet_time > 0 and api_time > 0:
            render_data_source_comparison(parquet_time, api_time)
        else:
            st.info("Please visit both 'Analytics (Parquet)' and 'Analytics (API)' tabs first to compare load times.")
    
    with tab4:
        render_performance_tab()

if __name__ == "__main__":
    sys.argv = ["streamlit", "run", __file__, "--server.port=8501"]
    render_streamlit()