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
# 'matplotlib',
# 'seaborn',
# 'mlflow',
# 'scikit-learn',
# ]
# ///


from io import BytesIO
from pathlib import Path
import os
import pandas as pd
from prefect import flow, task
import matplotlib.pyplot as plt
import seaborn as sns
import mlflow
import joblib
import mlflow.sklearn
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_squared_error, r2_score, mean_absolute_error
from sklearn.preprocessing import LabelEncoder
import numpy as np
import shutil

from config import BUCKET_SILVER,BUCKET_GOLD, get_minio_client


def train_data(data: pd.DataFrame) -> None:
    """Analyze data for machine learning preparation"""
    numeric_cols = ['amount', 'quantity']
    
    corr = data[numeric_cols].corr()

    fig, ax = plt.subplots(figsize=(8, 6))
    sns.heatmap(corr, annot=True, fmt=".2f", cmap='coolwarm', ax=ax, 
                center=0, square=True, linewidths=1)
    plt.title('Correlation Matrix - Numeric Features', fontsize=14)
    plt.tight_layout()
    plt.savefig('correlation_matrix.png')
    plt.close()
    
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))
    
    sns.histplot(data=data, x='amount', bins=30, kde=True, ax=ax1)
    ax1.set_title('Distribution of Purchase Amount', fontsize=14)
    ax1.set_xlabel('Amount ($)')
    ax1.set_ylabel('Frequency')
    
    sns.boxplot(data=data, y='amount', ax=ax2)
    ax2.set_title('Amount Distribution - Box Plot', fontsize=14)
    ax2.set_ylabel('Amount ($)')
    
    plt.tight_layout()
    plt.savefig('amount_distribution.png')
    plt.close()
    
    fig, ax = plt.subplots(figsize=(10, 5))
    sns.histplot(data=data, x='quantity', bins=range(1, 5), kde=False, ax=ax)
    ax.set_title('Distribution of Quantity Purchased', fontsize=14)
    ax.set_xlabel('Quantity')
    ax.set_ylabel('Frequency')
    plt.tight_layout()
    plt.savefig('quantity_distribution.png')
    plt.close()
    
    fig, ax = plt.subplots(figsize=(10, 6))
    sns.scatterplot(data=data, x='quantity', y='amount', alpha=0.5, ax=ax)
    ax.set_title('Relationship: Quantity vs Amount', fontsize=14)
    ax.set_xlabel('Quantity')
    ax.set_ylabel('Amount ($)')
    plt.tight_layout()
    plt.savefig('quantity_vs_amount.png')
    plt.close()
    
    if 'product' in data.columns:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 6))
        
        product_counts = data['product'].value_counts()
        product_counts.head(10).plot(kind='bar', ax=ax1)
        ax1.set_title('Top 10 Products by Purchase Frequency', fontsize=14)
        ax1.set_xlabel('Product')
        ax1.set_ylabel('Number of Purchases')
        ax1.tick_params(axis='x', rotation=45)
        
        product_avg_amount = data.groupby('product')['amount'].mean().sort_values(ascending=False)
        product_avg_amount.head(10).plot(kind='bar', ax=ax2)
        ax2.set_title('Top 10 Products by Average Amount', fontsize=14)
        ax2.set_xlabel('Product')
        ax2.set_ylabel('Average Amount ($)')
        ax2.tick_params(axis='x', rotation=45)
        
        plt.tight_layout()
        plt.savefig('product_analysis.png')
        plt.close()
    
    if 'country' in data.columns:
        fig, ax = plt.subplots(figsize=(12, 6))
        country_counts = data['country'].value_counts()
        country_counts.plot(kind='bar', ax=ax)
        ax.set_title('Purchases by Country', fontsize=14)
        ax.set_xlabel('Country')
        ax.set_ylabel('Number of Purchases')
        ax.tick_params(axis='x', rotation=45)
        plt.tight_layout()
        plt.savefig('country_analysis.png')
        plt.close()

    if 'id_client' in data.columns:
        client_stats = data.groupby('id_client').agg({
            'amount': ['sum', 'mean', 'count'],
            'quantity': 'sum'
        }).reset_index()
        client_stats.columns = ['id_client', 'total_amount', 'avg_amount', 
                                'purchase_count', 'total_quantity']
        client_stats.to_csv('client_features.csv', index=False)


def prepare_features(data: pd.DataFrame) -> tuple:
    """Prepare features for ML model WITHOUT data leakage"""
    df = data.copy()
    
    le_product = LabelEncoder()
    le_country = LabelEncoder()
    
    df['product_encoded'] = le_product.fit_transform(df['product'])
    df['country_encoded'] = le_country.fit_transform(df['country'])

    df['date_inscription'] = pd.to_datetime(df['date_inscription'])
    df['date_purchase'] = pd.to_datetime(df['date_purchase'])
    df['days_since_registration'] = (df['date_purchase'] - df['date_inscription']).dt.days
    
    df['purchase_month'] = df['date_purchase'].dt.month
    df['purchase_day_of_week'] = df['date_purchase'].dt.dayofweek

    df = df.sort_values(['id_client', 'date_purchase'])
    
    client_historical = df.groupby('id_client').apply(
        lambda x: pd.DataFrame({
            'purchase_count_historical': range(len(x)), 
            'total_spent_historical': x['amount'].shift(1).expanding().sum(),  
            'avg_spent_historical': x['amount'].shift(1).expanding().mean(), 
            'quantity_sum_historical': x['quantity'].shift(1).expanding().sum(), 
        }, index=x.index)
    ).reset_index(level=0, drop=True)
    
    df = df.join(client_historical)
    
    df['total_spent_historical'] = df['total_spent_historical'].fillna(0)
    df['avg_spent_historical'] = df['avg_spent_historical'].fillna(0)
    df['quantity_sum_historical'] = df['quantity_sum_historical'].fillna(0)
    
  
    feature_cols = [
        'quantity',                      
        'product_encoded',               
        'country_encoded',             
        'days_since_registration',       
        'purchase_month',               
        'purchase_day_of_week',          
        'purchase_count_historical',    
        'total_spent_historical',        
        'avg_spent_historical',          
        'quantity_sum_historical'       
    ]
    
    X = df[feature_cols].fillna(0)
    y = df['amount']
    
    return X, y, le_product, le_country


def evaluate_model_performance(y_train, y_test, y_pred_train, y_pred_test, model_name="Model"):
    """Evaluate and interpret model performance"""
    
    train_rmse = np.sqrt(mean_squared_error(y_train, y_pred_train))
    test_rmse = np.sqrt(mean_squared_error(y_test, y_pred_test))
    train_r2 = r2_score(y_train, y_pred_train)
    test_r2 = r2_score(y_test, y_pred_test)
    train_mae = mean_absolute_error(y_train, y_pred_train)
    test_mae = mean_absolute_error(y_test, y_pred_test)
    
    baseline_pred = np.full(len(y_test), y_train.mean())
    baseline_rmse = np.sqrt(mean_squared_error(y_test, baseline_pred))
    baseline_mae = mean_absolute_error(y_test, baseline_pred)
    
    mape = np.mean(np.abs((y_test - y_pred_test) / y_test)) * 100
    
    return {
        'train_rmse': train_rmse,
        'test_rmse': test_rmse,
        'train_r2': train_r2,
        'test_r2': test_r2,
        'train_mae': train_mae,
        'test_mae': test_mae,
        'mape': mape,
        'baseline_rmse': baseline_rmse,
        'improvement_over_baseline': ((baseline_rmse - test_rmse) / baseline_rmse * 100)
    }


@task(name="Train ML Model with MLflow")
def train_ml_model(data: pd.DataFrame, experiment_name: str = "purchase_prediction"):
    
    mlruns_dir = Path("./mlruns")
    if mlruns_dir.exists():
        shutil.rmtree(mlruns_dir)
    
    mlruns_dir.mkdir(exist_ok=True)
    
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", str(mlruns_dir.absolute()))
    mlflow.set_tracking_uri(tracking_uri)
    
    
    try:
        experiment = mlflow.get_experiment_by_name(experiment_name)
        if experiment is None:
            experiment_id = mlflow.create_experiment(experiment_name)
        else:
            experiment_id = experiment.experiment_id
        mlflow.set_experiment(experiment_name)
    except Exception as e:
        experiment_id = "0"
    
    X, y, le_product, le_country = prepare_features(data)
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
    
    with mlflow.start_run(run_name="random_forest_baseline") as run:
        
        n_estimators = 100
        max_depth = 10
        random_state = 42
        
        mlflow.log_param("model_type", "RandomForestRegressor")
        mlflow.log_param("n_estimators", n_estimators)
        mlflow.log_param("max_depth", max_depth)
        mlflow.log_param("random_state", random_state)
        mlflow.log_param("test_size", 0.2)
        mlflow.log_param("n_features", X_train.shape[1])
        mlflow.log_param("n_samples", X_train.shape[0])
        
        model = RandomForestRegressor(
            n_estimators=n_estimators,
            max_depth=max_depth,
            random_state=random_state,
            n_jobs=-1
        )
        model.fit(X_train, y_train)
        
        y_pred_train = model.predict(X_train)
        y_pred_test = model.predict(X_test)

        metrics = evaluate_model_performance(
            y_train, y_test, y_pred_train, y_pred_test,
            model_name="Random Forest Regressor"
        )

        for metric_name, metric_value in metrics.items():
            mlflow.log_metric(metric_name, metric_value)
        
        feature_importance = pd.DataFrame({
            'feature': X.columns,
            'importance': model.feature_importances_
        }).sort_values('importance', ascending=False)
        
        fig, ax = plt.subplots(figsize=(10, 6))
        sns.barplot(data=feature_importance, x='importance', y='feature', ax=ax)
        ax.set_title('Feature Importance', fontsize=14)
        plt.tight_layout()
        plt.savefig('feature_importance.png')
        mlflow.log_artifact('feature_importance.png')
        plt.close()

        fig, ax = plt.subplots(figsize=(10, 6))
        ax.scatter(y_test, y_pred_test, alpha=0.5)
        ax.plot([y_test.min(), y_test.max()], [y_test.min(), y_test.max()], 'r--', lw=2)
        ax.set_xlabel('Actual Amount')
        ax.set_ylabel('Predicted Amount')
        ax.set_title('Predictions vs Actual Values')
        plt.tight_layout()
        plt.savefig('predictions_vs_actual.png')
        mlflow.log_artifact('predictions_vs_actual.png')
        plt.close()
        
        artifacts = [
            'correlation_matrix.png',
            'amount_distribution.png',
            'quantity_distribution.png',
            'quantity_vs_amount.png',
            'product_analysis.png',
            'country_analysis.png'
        ]
        for artifact in artifacts:
            if Path(artifact).exists():
                mlflow.log_artifact(artifact)
        
        try:
            mlflow.sklearn.log_model(
                model, 
                "model",
                input_example=X_train.head(5)
            )
        except Exception as e:
            print(f"Error logging model: {e}")
        
  
        joblib.dump(le_product, 'product_encoder.pkl')
        joblib.dump(le_country, 'country_encoder.pkl')
        mlflow.log_artifact('product_encoder.pkl')
        mlflow.log_artifact('country_encoder.pkl')
        
        mlflow.log_dict({
            "features": list(X.columns),
            "target": "amount",
            "n_samples": len(X),
            "n_features": len(X.columns)
        }, "dataset_info.json")

        return model, run.info.run_id


@flow(name="Gold Ingestion Flow")
def gold_ingestion_flow() -> pd.DataFrame:
    minio_client = get_minio_client()
    if not minio_client.bucket_exists(BUCKET_GOLD):
        minio_client.make_bucket(BUCKET_GOLD)
    
    response = minio_client.get_object(BUCKET_SILVER, 'purchases_test.csv')
    purchases_df = pd.read_csv(BytesIO(response.read()))
    response.close()
    response.release_conn()
    
    clients_response = minio_client.get_object(BUCKET_SILVER, "clients_test.csv")
    clients_df = pd.read_csv(BytesIO(clients_response.read()))
    clients_response.close()
    clients_response.release_conn()
    
    joint_df = purchases_df.merge(clients_df, left_on='id_client', right_on='id_client', how='left')
    return joint_df


if __name__ == "__main__":
    script_dir = Path(__file__).parent
    os.chdir(script_dir)
    
    data = gold_ingestion_flow()
    
    train_data(data)

    model, run_id = train_ml_model(data)