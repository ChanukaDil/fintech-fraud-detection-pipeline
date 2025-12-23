"""
FinTech Fraud Detection - ETL Pipeline DAG
Runs every 6 hours to process validated transactions and move to Data Warehouse
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
import sys
sys.path.append('/opt/airflow/scripts')
from etl_processor import ETLProcessor

# Default arguments for the DAG
default_args = {
    'owner': 'fraud_detection_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1)
}

# Initialize ETL Processor
etl_processor = ETLProcessor()


def extract_unprocessed_transactions(**context):
    """
    Extract all unprocessed transactions from PostgreSQL
    Excludes fraud transactions
    """
    execution_date = context['execution_date']
    batch_id = execution_date.strftime('%Y%m%d_%H%M%S')
    
    print("=" * 80)
    print(f" EXTRACTION PHASE - Batch ID: {batch_id}")
    print("=" * 80)
    
    # Extract transactions
    df = etl_processor.extract_transactions()
    
    if df.empty:
        print("  No unprocessed transactions found")
        context['task_instance'].xcom_push(key='transaction_count', value=0)
        context['task_instance'].xcom_push(key='batch_id', value=batch_id)
        return
    
    print(f" Extracted {len(df)} transactions")
    print(f"   Date Range: {df['timestamp'].min()} to {df['timestamp'].max()}")
    print(f"   Total Amount: ${df['amount'].sum():,.2f}")
    
    # Save to XCom
    context['task_instance'].xcom_push(key='transaction_count', value=len(df))
    context['task_instance'].xcom_push(key='batch_id', value=batch_id)
    context['task_instance'].xcom_push(key='total_amount', value=float(df['amount'].sum()))
    
    # Save DataFrame to temporary location
    temp_path = f'/tmp/transactions_{batch_id}.parquet'
    df.to_parquet(temp_path, index=False)
    context['task_instance'].xcom_push(key='temp_path', value=temp_path)
    
    print("=" * 80)


def transform_transactions(**context):
    """
    Transform transactions: Clean, enrich, validate
    """
    batch_id = context['task_instance'].xcom_pull(key='batch_id', task_ids='extract_transactions')
    transaction_count = context['task_instance'].xcom_pull(key='transaction_count', task_ids='extract_transactions')
    
    if transaction_count == 0:
        print("  No transactions to transform")
        return
    
    print("=" * 80)
    print(f"  TRANSFORMATION PHASE - Batch ID: {batch_id}")
    print("=" * 80)
    
    temp_path = context['task_instance'].xcom_pull(key='temp_path', task_ids='extract_transactions')
    
    # Transform transactions
    transformed_df = etl_processor.transform_transactions(temp_path, batch_id)
    
    print(f" Transformed {len(transformed_df)} transactions")
    print(f"   Added batch_id: {batch_id}")
    print(f"   Validated amounts: ${transformed_df['amount'].sum():,.2f}")
    
    # Save transformed data
    transformed_path = f'/tmp/transformed_{batch_id}.parquet'
    transformed_df.to_parquet(transformed_path, index=False)
    context['task_instance'].xcom_push(key='transformed_path', value=transformed_path)
    
    print("=" * 80)


def load_to_data_warehouse(**context):
    """
    Load validated transactions to Data Warehouse (Parquet + PostgreSQL)
    """
    batch_id = context['task_instance'].xcom_pull(key='batch_id', task_ids='extract_transactions')
    transaction_count = context['task_instance'].xcom_pull(key='transaction_count', task_ids='extract_transactions')
    
    if transaction_count == 0:
        print("  No transactions to load")
        return
    
    print("=" * 80)
    print(f" LOAD PHASE - Batch ID: {batch_id}")
    print("=" * 80)
    
    transformed_path = context['task_instance'].xcom_pull(key='transformed_path', task_ids='transform_transactions')
    
    # Load to Data Warehouse
    warehouse_path, db_count = etl_processor.load_to_warehouse(transformed_path, batch_id)
    
    print(f" Data Warehouse Load Complete")
    print(f"   Parquet File: {warehouse_path}")
    print(f"   PostgreSQL Records: {db_count}")
    
    context['task_instance'].xcom_push(key='warehouse_path', value=warehouse_path)
    context['task_instance'].xcom_push(key='loaded_count', value=db_count)
    
    print("=" * 80)


def mark_transactions_processed(**context):
    """
    Mark transactions as processed in the database
    """
    batch_id = context['task_instance'].xcom_pull(key='batch_id', task_ids='extract_transactions')
    transaction_count = context['task_instance'].xcom_pull(key='transaction_count', task_ids='extract_transactions')
    
    if transaction_count == 0:
        print("  No transactions to mark")
        return
    
    print("=" * 80)
    print(f"  MARKING PROCESSED - Batch ID: {batch_id}")
    print("=" * 80)
    
    # Mark as processed
    updated_count = etl_processor.mark_as_processed(batch_id)
    
    print(f" Marked {updated_count} transactions as processed")
    print("=" * 80)


def generate_etl_summary(**context):
    """
    Generate ETL summary statistics
    """
    batch_id = context['task_instance'].xcom_pull(key='batch_id', task_ids='extract_transactions')
    transaction_count = context['task_instance'].xcom_pull(key='transaction_count', task_ids='extract_transactions')
    total_amount = context['task_instance'].xcom_pull(key='total_amount', task_ids='extract_transactions')
    loaded_count = context['task_instance'].xcom_pull(key='loaded_count', task_ids='load_to_warehouse')
    warehouse_path = context['task_instance'].xcom_pull(key='warehouse_path', task_ids='load_to_warehouse')
    
    print("\n" + "=" * 80)
    print(" ETL PIPELINE SUMMARY")
    print("=" * 80)
    print(f"Batch ID: {batch_id}")
    print(f"Execution Time: {context['execution_date']}")
    print(f"")
    print(f" EXTRACTION:")
    print(f"   Transactions Extracted: {transaction_count}")
    print(f"   Total Amount: ${total_amount:,.2f}" if total_amount else "   Total Amount: $0.00")
    print(f"")
    print(f" LOADING:")
    print(f"   Loaded to PostgreSQL: {loaded_count if loaded_count else 0}")
    print(f"   Data Warehouse Path: {warehouse_path if warehouse_path else 'N/A'}")
    print(f"")
    print(f" ETL Pipeline Completed Successfully")
    print("=" * 80 + "\n")


# Define the DAG
with DAG(
    dag_id='fraud_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline to process validated transactions every 6 hours',
    schedule_interval='0 */6 * * *',  # Every 6 hours at minute 0
    start_date=days_ago(1),
    catchup=False,
    tags=['fraud-detection', 'etl', 'data-warehouse']
) as dag:
    
    # Task 1: Extract unprocessed transactions
    extract_task = PythonOperator(
        task_id='extract_transactions',
        python_callable=extract_unprocessed_transactions,
        provide_context=True
    )
    
    # Task 2: Transform transactions
    transform_task = PythonOperator(
        task_id='transform_transactions',
        python_callable=transform_transactions,
        provide_context=True
    )
    
    # Task 3: Load to Data Warehouse
    load_task = PythonOperator(
        task_id='load_to_warehouse',
        python_callable=load_to_data_warehouse,
        provide_context=True
    )
    
    # Task 4: Mark transactions as processed
    mark_processed_task = PythonOperator(
        task_id='mark_transactions_processed',
        python_callable=mark_transactions_processed,
        provide_context=True
    )
    
    # Task 5: Generate summary
    summary_task = PythonOperator(
        task_id='generate_etl_summary',
        python_callable=generate_etl_summary,
        provide_context=True
    )
    
    # Define task dependencies
    extract_task >> transform_task >> load_task >> mark_processed_task >> summary_task