"""
FinTech Fraud Detection - Reconciliation Report DAG
Runs daily to generate reconciliation reports and fraud analytics
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import sys
sys.path.append('/opt/airflow/scripts')
from report_generator import ReportGenerator

# Default arguments
default_args = {
    'owner': 'fraud_detection_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

# Initialize Report Generator
report_generator = ReportGenerator()


def generate_daily_reconciliation(**context):
    """
    Generate daily reconciliation report
    Compare Total Ingress Amount vs Validated Amount
    """
    execution_date = context['execution_date']
    report_date = execution_date.date()
    
    print("=" * 80)
    print(f" RECONCILIATION REPORT - {report_date}")
    print("=" * 80)
    
    # Generate reconciliation report
    report_data = report_generator.generate_reconciliation_report(report_date)
    
    if report_data is None:
        print("  No data available for reconciliation")
        return
    
    print("\n" + "=" * 80)
    print(" FINANCIAL RECONCILIATION")
    print("=" * 80)
    print(f"Total Transactions: {report_data['total_transactions']:,}")
    print(f"Total Ingress Amount: ${report_data['total_ingress_amount']:,.2f}")
    print(f"")
    print(f"Validated Transactions: {report_data['validated_transactions']:,}")
    print(f"Validated Amount: ${report_data['validated_amount']:,.2f}")
    print(f"")
    print(f"Fraud Transactions: {report_data['fraud_transactions']:,}")
    print(f"Fraud Amount: ${report_data['fraud_amount']:,.2f}")
    print(f"")
    print(f"Reconciliation Status: {report_data['reconciliation_status']}")
    print("=" * 80 + "\n")
    
    # Save report data to XCom
    context['task_instance'].xcom_push(key='report_data', value=report_data)


def generate_fraud_analytics(**context):
    """
    Generate fraud analytics by merchant category
    """
    execution_date = context['execution_date']
    
    print("=" * 80)
    print(f" FRAUD ANALYTICS BY MERCHANT CATEGORY")
    print("=" * 80)
    
    # Generate fraud analytics
    analytics_df = report_generator.generate_fraud_analytics()
    
    if analytics_df.empty:
        print("  No fraud data available for analysis")
        return
    
    print(f"\n Fraud Analysis Complete")
    print(f"   Total Categories Affected: {len(analytics_df)}")
    print(f"   Total Fraud Cases: {analytics_df['fraud_count'].sum():,}")
    print(f"   Total Fraud Amount: ${analytics_df['total_fraud_amount'].sum():,.2f}")
    print("\n Top 5 Categories by Fraud Amount:")
    print("-" * 80)
    
    top_categories = analytics_df.nlargest(5, 'total_fraud_amount')
    for idx, row in top_categories.iterrows():
        print(f"{idx+1}. {row['merchant_category']}: "
              f"{row['fraud_count']} cases, "
              f"${row['total_fraud_amount']:,.2f}")
    
    print("=" * 80 + "\n")


def export_reports_to_csv(**context):
    """
    Export reports to CSV files for stakeholders
    """
    execution_date = context['execution_date']
    report_date = execution_date.date()
    
    print("=" * 80)
    print(f" EXPORTING REPORTS - {report_date}")
    print("=" * 80)
    
    # Export reconciliation report
    reconciliation_path = report_generator.export_reconciliation_csv(report_date)
    
    # Export fraud analytics
    analytics_path = report_generator.export_fraud_analytics_csv()
    
    print(f"\n Reports Exported Successfully")
    print(f"   Reconciliation Report: {reconciliation_path}")
    print(f"   Fraud Analytics Report: {analytics_path}")
    print("=" * 80 + "\n")
    
    # Save paths to XCom
    context['task_instance'].xcom_push(key='reconciliation_csv', value=reconciliation_path)
    context['task_instance'].xcom_push(key='analytics_csv', value=analytics_path)


def generate_executive_summary(**context):
    """
    Generate executive summary for stakeholders
    """
    execution_date = context['execution_date']
    report_date = execution_date.date()
    report_data = context['task_instance'].xcom_pull(key='report_data', task_ids='generate_reconciliation')
    
    if report_data is None:
        print("  No data available for executive summary")
        return
    
    # Generate summary
    summary_path = report_generator.generate_executive_summary(report_date, report_data)
    
    print("\n" + "=" * 80)
    print(f" EXECUTIVE SUMMARY GENERATED")
    print("=" * 80)
    print(f"Report Date: {report_date}")
    print(f"File Location: {summary_path}")
    print(f"")
    print(f" KEY METRICS:")
    print(f"   Transaction Volume: {report_data['total_transactions']:,}")
    print(f"   Fraud Detection Rate: {(report_data['fraud_transactions'] / max(report_data['total_transactions'], 1) * 100):.2f}%")
    print(f"   Amount at Risk: ${report_data['fraud_amount']:,.2f}")
    print(f"   Protected Amount: ${report_data['validated_amount']:,.2f}")
    print("=" * 80 + "\n")


# Define the DAG
with DAG(
    dag_id='fraud_reconciliation_reports',
    default_args=default_args,
    description='Generate daily reconciliation reports and fraud analytics',
    schedule_interval='0 0 * * *',  # Daily at midnight
    start_date=days_ago(1),
    catchup=False,
    tags=['fraud-detection', 'reporting', 'reconciliation']
) as dag:
    
    # Task 1: Generate reconciliation report
    reconciliation_task = PythonOperator(
        task_id='generate_reconciliation',
        python_callable=generate_daily_reconciliation,
        provide_context=True
    )
    
    # Task 2: Generate fraud analytics
    analytics_task = PythonOperator(
        task_id='generate_fraud_analytics',
        python_callable=generate_fraud_analytics,
        provide_context=True
    )
    
    # Task 3: Export reports to CSV
    export_task = PythonOperator(
        task_id='export_reports',
        python_callable=export_reports_to_csv,
        provide_context=True
    )
    
    # Task 4: Generate executive summary
    summary_task = PythonOperator(
        task_id='generate_executive_summary',
        python_callable=generate_executive_summary,
        provide_context=True
    )
    
    # Define task dependencies
    [reconciliation_task, analytics_task] >> export_task >> summary_task