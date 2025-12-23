"""
ETL Processor - Extract, Transform, Load logic for validated transactions
"""

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime
import os

class ETLProcessor:
    """Handles ETL operations for validated transactions"""
    
    def __init__(self):
        """Initialize database connection parameters"""
        self.db_config = {
            'host': os.getenv('POSTGRES_HOST', 'postgres'),
            'port': os.getenv('POSTGRES_PORT', '5432'),
            'database': os.getenv('POSTGRES_DB', 'fraud_detection'),
            'user': os.getenv('POSTGRES_USER', 'fraud_admin'),
            'password': os.getenv('POSTGRES_PASSWORD', 'fraud_secure_123')
        }
    
    def get_connection(self):
        """Create database connection"""
        return psycopg2.connect(**self.db_config)
    
    def extract_transactions(self):
        """
        Extract unprocessed transactions from PostgreSQL
        Excludes transactions flagged as fraud
        """
        query = """
        SELECT 
            t.transaction_id,
            t.user_id,
            t.timestamp,
            t.merchant_category,
            t.amount,
            t.location,
            t.country_code,
            t.ingested_at
        FROM fraud_system.transactions t
        WHERE t.is_processed = FALSE
          AND t.transaction_id NOT IN (
              SELECT transaction_id 
              FROM fraud_system.fraud_alerts
          )
        ORDER BY t.timestamp
        """
        
        conn = self.get_connection()
        try:
            df = pd.read_sql(query, conn)
            return df
        finally:
            conn.close()
    
    def transform_transactions(self, parquet_path, batch_id):
        """
        Transform transactions: Add batch_id, validate data
        """
        df = pd.read_parquet(parquet_path)
        
        # Add batch identifier
        df['batch_id'] = batch_id
        
        # Add validation timestamp
        df['validated_at'] = datetime.now()
        
        # Ensure proper data types
        df['amount'] = df['amount'].astype(float)
        df['timestamp'] = pd.to_datetime(df['timestamp'])
        
        # Remove duplicates
        df = df.drop_duplicates(subset=['transaction_id'])
        
        return df
    
    def load_to_warehouse(self, transformed_path, batch_id):
        """
        Load validated transactions to:
        1. Data Warehouse (Parquet files)
        2. PostgreSQL validated_transactions table
        """
        df = pd.read_parquet(transformed_path)
        
        # 1. Save to Data Warehouse (Parquet)
        warehouse_path = f'/opt/airflow/reports/warehouse/validated_transactions_{batch_id}.parquet'
        os.makedirs(os.path.dirname(warehouse_path), exist_ok=True)
        df.to_parquet(warehouse_path, index=False, compression='snappy')
        
        # 2. Load to PostgreSQL
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Prepare data for insertion
            records = df[[
                'transaction_id', 'user_id', 'timestamp', 
                'merchant_category', 'amount', 'location', 
                'country_code', 'batch_id'
            ]].values.tolist()
            
            # Insert into validated_transactions table
            insert_query = """
            INSERT INTO fraud_system.validated_transactions
            (transaction_id, user_id, timestamp, merchant_category, 
             amount, location, country_code, batch_id)
            VALUES %s
            ON CONFLICT (transaction_id) DO NOTHING
            """
            
            execute_values(cursor, insert_query, records)
            conn.commit()
            
            return warehouse_path, len(records)
            
        finally:
            cursor.close()
            conn.close()
    
    def mark_as_processed(self, batch_id):
        """
        Mark transactions as processed in the transactions table
        """
        query = """
        UPDATE fraud_system.transactions
        SET is_processed = TRUE
        WHERE transaction_id IN (
            SELECT transaction_id 
            FROM fraud_system.validated_transactions
            WHERE batch_id = %s
        )
        """
        
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute(query, (batch_id,))
            updated_count = cursor.rowcount
            conn.commit()
            return updated_count
        finally:
            cursor.close()
            conn.close()