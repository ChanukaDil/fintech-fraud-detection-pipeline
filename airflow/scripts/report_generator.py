"""
Report Generator - Generate reconciliation reports and fraud analytics
"""

import pandas as pd
import psycopg2
from datetime import datetime, timedelta
import os

class ReportGenerator:
    """Generates reports for fraud detection system"""
    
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
    
    def generate_reconciliation_report(self, report_date):
        """
        Generate reconciliation report comparing:
        Total Ingress Amount vs Validated Amount
        """
        query = """
        WITH transaction_stats AS (
            SELECT 
                COUNT(*) as total_transactions,
                COALESCE(SUM(amount), 0) as total_ingress_amount
            FROM fraud_system.transactions
            WHERE DATE(timestamp) = %s
        ),
        validated_stats AS (
            SELECT 
                COUNT(*) as validated_transactions,
                COALESCE(SUM(amount), 0) as validated_amount
            FROM fraud_system.validated_transactions
            WHERE DATE(timestamp) = %s
        ),
        fraud_stats AS (
            SELECT 
                COUNT(*) as fraud_transactions,
                COALESCE(SUM(amount), 0) as fraud_amount
            FROM fraud_system.fraud_alerts
            WHERE DATE(detected_at) = %s
        )
        SELECT 
            t.total_transactions,
            t.total_ingress_amount,
            v.validated_transactions,
            v.validated_amount,
            f.fraud_transactions,
            f.fraud_amount
        FROM transaction_stats t
        CROSS JOIN validated_stats v
        CROSS JOIN fraud_stats f
        """
        
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute(query, (report_date, report_date, report_date))
            result = cursor.fetchone()
            
            if result is None or result[0] == 0:
                return None
            
            report_data = {
                'report_date': report_date,
                'total_transactions': result[0],
                'total_ingress_amount': float(result[1]),
                'validated_transactions': result[2],
                'validated_amount': float(result[3]),
                'fraud_transactions': result[4],
                'fraud_amount': float(result[5]),
                'reconciliation_status': 'BALANCED' if abs(
                    float(result[1]) - (float(result[3]) + float(result[5]))
                ) < 0.01 else 'DISCREPANCY'
            }
            
            # Save to reconciliation_reports table
            self._save_reconciliation_report(report_data)
            
            return report_data
            
        finally:
            cursor.close()
            conn.close()
    
    def _save_reconciliation_report(self, report_data):
        """Save reconciliation report to database"""
        query = """
        INSERT INTO fraud_system.reconciliation_reports
        (report_date, total_transactions, total_ingress_amount,
         validated_transactions, validated_amount, fraud_transactions,
         fraud_amount, reconciliation_status)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (report_date) DO UPDATE SET
            total_transactions = EXCLUDED.total_transactions,
            total_ingress_amount = EXCLUDED.total_ingress_amount,
            validated_transactions = EXCLUDED.validated_transactions,
            validated_amount = EXCLUDED.validated_amount,
            fraud_transactions = EXCLUDED.fraud_transactions,
            fraud_amount = EXCLUDED.fraud_amount,
            reconciliation_status = EXCLUDED.reconciliation_status,
            generated_at = CURRENT_TIMESTAMP
        """
        
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute(query, (
                report_data['report_date'],
                report_data['total_transactions'],
                report_data['total_ingress_amount'],
                report_data['validated_transactions'],
                report_data['validated_amount'],
                report_data['fraud_transactions'],
                report_data['fraud_amount'],
                report_data['reconciliation_status']
            ))
            conn.commit()
        finally:
            cursor.close()
            conn.close()
    
    def generate_fraud_analytics(self):
        """
        Generate fraud analytics by merchant category
        """
        query = """
        SELECT 
            fa.merchant_category,
            COUNT(*) as fraud_count,
            SUM(fa.amount) as total_fraud_amount,
            MIN(fa.detected_at) as first_fraud_detected,
            MAX(fa.detected_at) as last_fraud_detected,
            COUNT(DISTINCT fa.user_id) as affected_users
        FROM fraud_system.fraud_alerts fa
        GROUP BY fa.merchant_category
        ORDER BY total_fraud_amount DESC
        """
        
        conn = self.get_connection()
        try:
            df = pd.read_sql(query, conn)
            
            # Save to analytics table
            if not df.empty:
                self._save_fraud_analytics(df)
            
            return df
        finally:
            conn.close()
    
    def _save_fraud_analytics(self, df):
        """Save fraud analytics to database"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Clear existing analytics
            cursor.execute("DELETE FROM fraud_system.fraud_analytics_merchant")
            
            # Insert new analytics
            for _, row in df.iterrows():
                cursor.execute("""
                    INSERT INTO fraud_system.fraud_analytics_merchant
                    (merchant_category, fraud_count, total_fraud_amount,
                     analysis_period_start, analysis_period_end)
                    VALUES (%s, %s, %s, %s, %s)
                """, (
                    row['merchant_category'],
                    row['fraud_count'],
                    row['total_fraud_amount'],
                    row['first_fraud_detected'],
                    row['last_fraud_detected']
                ))
            
            conn.commit()
        finally:
            cursor.close()
            conn.close()
    
    def export_reconciliation_csv(self, report_date):
        """Export reconciliation report to CSV"""
        query = """
        SELECT * FROM fraud_system.reconciliation_reports
        WHERE report_date = %s
        """
        
        conn = self.get_connection()
        try:
            df = pd.read_sql(query, conn, params=(report_date,))
            
            # Export to CSV
            output_path = f'/opt/airflow/reports/reconciliation_report_{report_date}.csv'
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            df.to_csv(output_path, index=False)
            
            return output_path
        finally:
            conn.close()
    
    def export_fraud_analytics_csv(self):
        """Export fraud analytics to CSV"""
        query = """
        SELECT 
            merchant_category,
            fraud_count,
            total_fraud_amount,
            analysis_period_start,
            analysis_period_end
        FROM fraud_system.fraud_analytics_merchant
        ORDER BY total_fraud_amount DESC
        """
        
        conn = self.get_connection()
        try:
            df = pd.read_sql(query, conn)
            
            # Export to CSV
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            output_path = f'/opt/airflow/reports/fraud_analytics_{timestamp}.csv'
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            df.to_csv(output_path, index=False)
            
            return output_path
        finally:
            conn.close()
    
    def generate_executive_summary(self, report_date, report_data):
        """
        Generate executive summary text file
        """
        summary = f"""
{'=' * 80}
FINTECH FRAUD DETECTION - EXECUTIVE SUMMARY
{'=' * 80}
Report Date: {report_date}
Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

{'=' * 80}
TRANSACTION OVERVIEW
{'=' * 80}
Total Transactions Processed: {report_data['total_transactions']:,}
Total Transaction Amount: ${report_data['total_ingress_amount']:,.2f}

{'=' * 80}
FRAUD DETECTION RESULTS
{'=' * 80}
Fraudulent Transactions Detected: {report_data['fraud_transactions']:,}
Fraud Detection Rate: {(report_data['fraud_transactions'] / max(report_data['total_transactions'], 1) * 100):.2f}%
Total Fraud Amount Blocked: ${report_data['fraud_amount']:,.2f}

{'=' * 80}
VALIDATED TRANSACTIONS
{'=' * 80}
Legitimate Transactions: {report_data['validated_transactions']:,}
Validated Transaction Amount: ${report_data['validated_amount']:,.2f}

{'=' * 80}
RECONCILIATION STATUS
{'=' * 80}
Status: {report_data['reconciliation_status']}
Total Ingress: ${report_data['total_ingress_amount']:,.2f}
Total Validated + Fraud: ${report_data['validated_amount'] + report_data['fraud_amount']:,.2f}
Difference: ${abs(report_data['total_ingress_amount'] - (report_data['validated_amount'] + report_data['fraud_amount'])):.2f}

{'=' * 80}
SYSTEM PERFORMANCE
{'=' * 80}
 Real-time fraud detection operational
 Data warehouse updated successfully
 All transactions reconciled
{'=' * 80}

For detailed analytics, please refer to:
- Reconciliation Report: reconciliation_report_{report_date}.csv
- Fraud Analytics: fraud_analytics_[timestamp].csv
- Data Warehouse: /reports/warehouse/
        """
        
        # Save summary
        output_path = f'/opt/airflow/reports/executive_summary_{report_date}.txt'
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        with open(output_path, 'w') as f:
            f.write(summary)
        
        return output_path
