from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import boto3
from sqlalchemy import create_engine

def etl():
    # MinIO config
    s3 = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='admin',
        aws_secret_access_key='password123'
    )

    bucket = 'datasets'              # Bucket name in MinIO
    key = 'data.csv'                 # CSV dataset uploaded to MinIO

    # Extract
    obj = s3.get_object(Bucket=bucket, Key=key)
    df = pd.read_csv(obj['Body'])

    # Clean
    df = df.dropna(subset=['tpep_pickup_datetime', 'tpep_dropoff_datetime',
                           'passenger_count', 'trip_distance', 'fare_amount'])
    df = df[df['trip_distance'] > 0]
    df = df[df['fare_amount'] > 0]
    df = df[(df['passenger_count'] > 0) & (df['passenger_count'] <= 6)]

    # Transform
    df['tpep_pickup_datetime'] = pd.to_datetime(df['tpep_pickup_datetime'])
    df['tpep_dropoff_datetime'] = pd.to_datetime(df['tpep_dropoff_datetime'])
    df['tip_percentage'] = df['tip_amount'] / df['fare_amount'].replace(0, 1)

    # Aggregate
    agg_df = (
        df.groupby('VendorID')
        .agg(
            avg_fare=('fare_amount', 'mean'),
            total_trips=('VendorID', 'count'),
            avg_tip_pct=('tip_percentage', 'mean'),
            avg_distance=('trip_distance', 'mean')
        )
        .reset_index()
    )

    # Load
    engine = create_engine('postgresql://airflow:airflow@postgres:5432/analytics')
    agg_df.to_sql('nyc_taxi_analytics', engine, if_exists='replace', index=False)

with DAG(
    dag_id='nyc_taxi_minio_postgres_pipeline',
    start_date=datetime(2024,1,1),
    schedule_interval=None,
    catchup=False
) as dag:

    run_etl = PythonOperator(
        task_id='run_etl',
        python_callable=etl
    )

    run_etl
