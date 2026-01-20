# Rendu Big Data - ELT Pipeline Project

## Overview
This project implements a complete ELT (Extract, Load, Transform) pipeline using modern data engineering tools:
- **MinIO**: Object storage (S3-compatible)
- **Prefect**: Workflow orchestration
- **Apache Spark**: Distributed data processing
- **MongoDB**: NoSQL database for analytics
- **Flask API**: REST API for data access
- **Metabase**: Business intelligence and visualization


## Quick Start

### 1. Clone the repository
```bash
git clone 
cd rendu-big-data
```

### 2. Start all services
```bash
docker-compose up -d
```

### 3. Verify services are running
```bash
docker-compose ps
```

### 4. Access the services

| Service | URL | Credentials |
|---------|-----|-------------|
| **MinIO Console** | http://localhost:9001 | User: `minioadmin`<br>Password: `minioadmin` |
| **Prefect UI** | http://localhost:4200 | No auth required |
| **Spark Master UI** | http://localhost:8081 | No auth required |
| **MongoDB** | `mongodb://localhost:27017` | No auth required |
| **Flask API** | http://localhost:5001 | No auth required |
| **Metabase** | http://localhost:3000 | Setup on first visit |

## Services Details

### MinIO (Object Storage)
- **Port**: 9000 (API), 9001 (Console)
- **Buckets**: bronze, silver, gold, sources
- Access at http://localhost:9001

### Prefect (Orchestration)
- **Port**: 4200
- Orchestrates data pipelines
- Access at http://localhost:4200

### Spark Cluster
- **Master UI**: http://localhost:8081
- **Workers**: 2 workers (ports 8082, 8083)
- **Client**: Container for running Spark jobs

### MongoDB
- **Port**: 27017
- Database: `analytics`
- Used for storing transformed data

### Flask API
- **Port**: 5001
- **Base URL**: http://localhost:5001

Available endpoints:
- `GET /health` - Health check
- `GET /collections` - List all MongoDB collections
- `GET /data/<collection>?limit=10` - Get data from a collection
- `GET /total_ca` - Total revenue
- `GET /ca_per_year` - Revenue per year
- `GET /most_sold_products` - Most sold products
- `GET /top_customers` - Top customers
- `GET /top_selling_countries` - Top selling countries
- `GET /new_clients_per_year` - New clients per year
- `GET /new_clients_per_month` - New clients per month

### Metabase (BI Tool)
- **Port**: 3000
- First-time setup required at http://localhost:3000/setup/

**To connect Metabase to MongoDB:**
1. Go to http://localhost:3000/setup/
2. Create admin account
3. Add MongoDB database:
   - Database type: MongoDB
   - Host: `mongo-db`
   - Port: `27017`
   - Database name: `analytics`

## Project Structure
```
rendu-big-data/
├── api/                      # Flask API
│   ├── script.py            # API endpoints
│   └── config.py            # Configuration
├── data/sources/            # Source CSV files
│   ├── clients.csv
│   └── purchases.csv
├── flows/                   # Prefect flows
│   ├── mongo/              # MongoDB flows
│   ├── original/           # Original flows
│   └── spark/              # Spark flows
├── script/                  # Utility scripts
│   └── generate_data.py    # Data generation script
├── streamlit/              # Streamlit dashboards
│   └── dashboard.py
├── docker-compose.yml      # Docker services configuration
└── README.md               # This file
```

## Development

### Run Flask API locally
```bash
cd api
pip install flask pymongo prefect minio pandas pyarrow python-dotenv
python script.py
```

### Generate test data
```bash
cd script
python generate_data.py
```

### Run streamlit with uv 

```bash
uv run --with streamlit --with plotly --with pandas --with pyarrow --with minio --with prefect --with faker --with python-dotenv --with pyspark==3.5.0 --with httpx streamlit run flows/spark/streamlit_dashbboard.py
```
