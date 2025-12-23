"""
FinTech Fraud Detection - Real-Time Fraud Detector
Processes transaction stream from Kafka and detects fraud patterns in real-time
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, current_timestamp, 
    expr, lit, concat, unix_timestamp, to_timestamp,
    count, sum as spark_sum, avg, max as spark_max, min as spark_min,
    lag, lead, pandas_udf, PandasUDFType, explode, array
)
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, TimestampType, BooleanType, IntegerType
)
from pyspark.sql.window import Window
import logging
import os
import sys
from datetime import datetime, timedelta

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout
)
logger = logging.getLogger(__name__)

# Configuration from environment variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
KAFKA_TOPIC = 'transactions'
POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_PORT = os.getenv('POSTGRES_PORT', '5432')
POSTGRES_DB = os.getenv('POSTGRES_DB', 'fraud_detection')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'fraud_admin')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'fraud_secure_123')

# PostgreSQL JDBC URL
POSTGRES_JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
POSTGRES_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver"
}

# Fraud detection thresholds
HIGH_VALUE_THRESHOLD = 5000.0  # Transactions above $5000
IMPOSSIBLE_TRAVEL_WINDOW_MINUTES = 10  # 10 minutes


class FraudDetector:
    """Real-time fraud detection using Spark Structured Streaming"""
    
    def __init__(self):
        """Initialize Spark Session"""
        self.spark = self._create_spark_session()
        logger.info("Fraud Detector initialized successfully")
        logger.info(f"Kafka Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
        logger.info(f"PostgreSQL Host: {POSTGRES_HOST}")
    
    def _create_spark_session(self):
        """Create Spark Session with optimized configurations"""
        spark = SparkSession.builder \
            .appName("FinTech-Fraud-Detector") \
            .config("spark.sql.streaming.schemaInference", "true") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.shuffle.partitions", "4") \
            .config("spark.streaming.kafka.consumer.cache.enabled", "false") \
            .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark Session created successfully")
        return spark
    
    def get_transaction_schema(self):
        """Define schema for incoming transaction data"""
        return StructType([
            StructField("transaction_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("merchant_category", StringType(), False),
            StructField("amount", DoubleType(), False),
            StructField("location", StringType(), False),
            StructField("country_code", StringType(), False),
            StructField("card_last_four", StringType(), True),
            StructField("is_fraud", BooleanType(), True),
            StructField("fraud_reason", StringType(), True)
        ])
    
    def read_from_kafka(self):
        """Read streaming data from Kafka"""
        logger.info(f"Reading from Kafka topic: {KAFKA_TOPIC}")
        
        df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", KAFKA_TOPIC) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .option("maxOffsetsPerTrigger", "1000") \
            .load()
        
        # Parse JSON from Kafka value
        schema = self.get_transaction_schema()
        transactions = df.selectExpr("CAST(value AS STRING)") \
            .select(from_json(col("value"), schema).alias("data")) \
            .select("data.*") \
            .withColumn("timestamp", to_timestamp(col("timestamp"))) \
            .withColumn("ingested_at", current_timestamp())
        
        logger.info("Successfully connected to Kafka stream")
        return transactions
    
    def detect_high_value_fraud(self, transactions_df):
        """
        Detect high-value fraud: Transactions > $5000
        """
        high_value_fraud = transactions_df \
            .filter(col("amount") > HIGH_VALUE_THRESHOLD) \
            .withColumn("fraud_type", lit("HIGH_VALUE")) \
            .withColumn("severity", 
                       expr("CASE WHEN amount > 10000 THEN 'CRITICAL' " +
                            "WHEN amount > 7500 THEN 'HIGH' " +
                            "ELSE 'MEDIUM' END")) \
            .withColumn("details", 
                       expr("to_json(struct(" +
                            "amount as detected_amount, " +
                            "merchant_category, " +
                            "location, " +
                            "country_code" +
                            "))")) \
            .select(
                col("transaction_id"),
                col("user_id"),
                col("fraud_type"),
                col("amount"),
                col("merchant_category"),
                col("location"),
                col("timestamp").alias("detected_at"),
                col("severity"),
                col("details")
            )
        
        return high_value_fraud
    
    def detect_impossible_travel_fraud(self, transactions_df):
        """
        Detect impossible travel fraud:
        Same user transacting from different countries within 10 minutes
        """
        # Create a window specification partitioned by user, ordered by timestamp
        user_window = Window.partitionBy("user_id").orderBy("timestamp")
        
        # Get previous transaction details for each user
        transactions_with_prev = transactions_df \
            .withColumn("prev_country", lag("country_code").over(user_window)) \
            .withColumn("prev_timestamp", lag("timestamp").over(user_window)) \
            .withColumn("prev_location", lag("location").over(user_window))
        
        # Calculate time difference in minutes
        impossible_travel = transactions_with_prev \
            .filter(col("prev_country").isNotNull()) \
            .withColumn("time_diff_minutes", 
                       (unix_timestamp("timestamp") - unix_timestamp("prev_timestamp")) / 60) \
            .filter(
                (col("country_code") != col("prev_country")) & 
                (col("time_diff_minutes") <= IMPOSSIBLE_TRAVEL_WINDOW_MINUTES) &
                (col("time_diff_minutes") > 0)
            ) \
            .withColumn("fraud_type", lit("IMPOSSIBLE_TRAVEL")) \
            .withColumn("severity", lit("CRITICAL")) \
            .withColumn("details", 
                       expr("to_json(struct(" +
                            "country_code as current_country, " +
                            "prev_country as previous_country, " +
                            "time_diff_minutes, " +
                            "location as current_location, " +
                            "prev_location as previous_location, " +
                            "amount" +
                            "))")) \
            .select(
                col("transaction_id"),
                col("user_id"),
                col("fraud_type"),
                col("amount"),
                col("merchant_category"),
                col("location"),
                col("timestamp").alias("detected_at"),
                col("severity"),
                col("details")
            )
        
        return impossible_travel
    
    def write_transactions_to_postgres(self, batch_df, batch_id):
        """Write all transactions to PostgreSQL"""
        try:
            # Select and rename columns to match database schema
            transactions_to_write = batch_df.select(
                col("transaction_id"),
                col("user_id"),
                col("timestamp"),
                col("merchant_category"),
                col("amount"),
                col("location"),
                col("country_code"),
                col("ingested_at")
            )
            
            # Write to PostgreSQL
            transactions_to_write.write \
                .jdbc(
                    url=POSTGRES_JDBC_URL,
                    table="fraud_system.transactions",
                    mode="append",
                    properties=POSTGRES_PROPERTIES
                )
            
            count = transactions_to_write.count()
            logger.info(f" Batch {batch_id}: Wrote {count} transactions to database")
            
        except Exception as e:
            logger.error(f" Error writing transactions to PostgreSQL (Batch {batch_id}): {e}")
    
    def write_fraud_alerts_to_postgres(self, batch_df, batch_id):
        """Write fraud alerts to PostgreSQL"""
        try:
            if batch_df.count() > 0:
                batch_df.write \
                    .jdbc(
                        url=POSTGRES_JDBC_URL,
                        table="fraud_system.fraud_alerts",
                        mode="append",
                        properties=POSTGRES_PROPERTIES
                    )
                
                count = batch_df.count()
                logger.warning(f" Batch {batch_id}: FRAUD DETECTED - {count} fraudulent transactions!")
                
                # Log fraud details
                fraud_summary = batch_df.groupBy("fraud_type", "severity").count()
                logger.warning(f"   Fraud Breakdown:")
                for row in fraud_summary.collect():
                    logger.warning(f"   - {row['fraud_type']} ({row['severity']}): {row['count']} cases")
            
        except Exception as e:
            logger.error(f" Error writing fraud alerts to PostgreSQL (Batch {batch_id}): {e}")
    
    def write_user_location_history(self, batch_df, batch_id):
        """Write user location history for impossible travel detection"""
        try:
            location_history = batch_df.select(
                col("user_id"),
                col("transaction_id"),
                col("country_code"),
                col("timestamp")
            )
            
            location_history.write \
                .jdbc(
                    url=POSTGRES_JDBC_URL,
                    table="fraud_system.user_location_history",
                    mode="append",
                    properties=POSTGRES_PROPERTIES
                )
            
        except Exception as e:
            logger.error(f" Error writing location history (Batch {batch_id}): {e}")
    
    def process_stream(self):
        """Main processing logic"""
        logger.info("=" * 80)
        logger.info(" Starting Real-Time Fraud Detection Engine")
        logger.info("=" * 80)
        logger.info(f"High Value Threshold: ${HIGH_VALUE_THRESHOLD:,.2f}")
        logger.info(f"Impossible Travel Window: {IMPOSSIBLE_TRAVEL_WINDOW_MINUTES} minutes")
        logger.info("=" * 80)
        
        # Read transactions from Kafka
        transactions = self.read_from_kafka()
        
        # Write all transactions to PostgreSQL
        transaction_writer = transactions.writeStream \
            .foreachBatch(self.write_transactions_to_postgres) \
            .outputMode("append") \
            .option("checkpointLocation", "/tmp/checkpoint/transactions") \
            .start()
        
        # Write user location history
        location_writer = transactions.writeStream \
            .foreachBatch(self.write_user_location_history) \
            .outputMode("append") \
            .option("checkpointLocation", "/tmp/checkpoint/locations") \
            .start()
        
        # Detect High-Value Fraud
        high_value_fraud = self.detect_high_value_fraud(transactions)
        
        high_value_writer = high_value_fraud.writeStream \
            .foreachBatch(self.write_fraud_alerts_to_postgres) \
            .outputMode("append") \
            .option("checkpointLocation", "/tmp/checkpoint/high_value_fraud") \
            .start()
        
        # Detect Impossible Travel Fraud
        impossible_travel_fraud = self.detect_impossible_travel_fraud(transactions)
        
        impossible_travel_writer = impossible_travel_fraud.writeStream \
            .foreachBatch(self.write_fraud_alerts_to_postgres) \
            .outputMode("append") \
            .option("checkpointLocation", "/tmp/checkpoint/impossible_travel") \
            .start()
        
        # Console output for monitoring (optional)
        console_writer = transactions \
            .select("transaction_id", "user_id", "amount", "merchant_category", "location") \
            .writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", "false") \
            .option("numRows", "5") \
            .start()
        
        logger.info(" All streaming queries started successfully")
        logger.info(" Monitoring for fraudulent activities...")
        
        # Wait for all streams to finish
        self.spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    try:
        detector = FraudDetector()
        detector.process_stream()
    except KeyboardInterrupt:
        logger.info("\n" + "=" * 80)
        logger.info("  Fraud Detector stopped by user")
        logger.info("=" * 80)
    except Exception as e:
        logger.error(f" Fatal error in Fraud Detector: {e}")
        sys.exit(1)
