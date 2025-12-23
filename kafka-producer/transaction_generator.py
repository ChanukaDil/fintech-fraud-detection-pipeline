"""
FinTech Fraud Detection - Transaction Generator
Generates realistic credit card transactions with controlled fraud injection
"""

import json
import time
import random
import uuid
from datetime import datetime, timedelta
from kafka import KafkaProducer
from faker import Faker
import logging
import os

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Initialize Faker for realistic data
fake = Faker()

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = 'transactions'
TRANSACTION_INTERVAL = 0.5  # seconds between transactions
FRAUD_PROBABILITY = 0.05  # 5% chance of fraud per transaction

# Merchant categories for realistic transactions
MERCHANT_CATEGORIES = [
    'Grocery', 'Restaurant', 'Gas Station', 'Electronics', 
    'Clothing', 'Pharmacy', 'Entertainment', 'Travel',
    'Online Shopping', 'Utilities', 'Healthcare', 'Education',
    'Automotive', 'Home Improvement', 'Jewelry', 'Hotels'
]

# Country codes for location diversity
COUNTRIES = [
    ('US', 'United States'), ('UK', 'United Kingdom'), ('CA', 'Canada'),
    ('AU', 'Australia'), ('DE', 'Germany'), ('FR', 'France'),
    ('JP', 'Japan'), ('IN', 'India'), ('BR', 'Brazil'),
    ('MX', 'Mexico'), ('SG', 'Singapore'), ('AE', 'UAE'),
    ('CN', 'China'), ('IT', 'Italy'), ('ES', 'Spain')
]

# Simulated user base
USERS = [f"USER_{str(i).zfill(4)}" for i in range(1, 101)]  # 100 users

# Track user locations for impossible travel fraud
user_last_location = {}
user_last_transaction_time = {}


class TransactionGenerator:
    """Generates realistic transaction data with fraud scenarios"""
    
    def __init__(self):
        """Initialize Kafka producer"""
        self.producer = self._create_kafka_producer()
        self.transaction_count = 0
        self.fraud_count = 0
        logger.info("Transaction Generator initialized successfully")
        logger.info(f"Connected to Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
        logger.info(f"Publishing to topic: {KAFKA_TOPIC}")
    
    def _create_kafka_producer(self):
        """Create Kafka producer with retry logic"""
        max_retries = 10
        retry_count = 0
        
        while retry_count < max_retries:
            try:
                producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=3,
                    max_in_flight_requests_per_connection=1
                )
                logger.info("Successfully connected to Kafka")
                return producer
            except Exception as e:
                retry_count += 1
                logger.warning(f"Failed to connect to Kafka (attempt {retry_count}/{max_retries}): {e}")
                time.sleep(5)
        
        raise Exception("Failed to connect to Kafka after maximum retries")
    
    def generate_normal_transaction(self, user_id):
        """Generate a normal (non-fraudulent) transaction"""
        country_code, country_name = random.choice(COUNTRIES)
        
        # Update user's last known location
        user_last_location[user_id] = country_code
        user_last_transaction_time[user_id] = datetime.now()
        
        transaction = {
            'transaction_id': str(uuid.uuid4()),
            'user_id': user_id,
            'timestamp': datetime.now().isoformat(),
            'merchant_category': random.choice(MERCHANT_CATEGORIES),
            'amount': round(random.uniform(5.0, 500.0), 2),
            'location': f"{fake.city()}, {country_name}",
            'country_code': country_code,
            'card_last_four': fake.credit_card_number()[-4:],
            'is_fraud': False,
            'fraud_reason': None
        }
        
        return transaction
    
    def generate_impossible_travel_fraud(self, user_id):
        """
        Generate impossible travel fraud scenario
        User makes transaction from two different countries within 10 minutes
        """
        # First transaction in country A
        country_a_code, country_a_name = random.choice(COUNTRIES[:5])  # Use first 5 countries
        
        first_transaction = {
            'transaction_id': str(uuid.uuid4()),
            'user_id': user_id,
            'timestamp': datetime.now().isoformat(),
            'merchant_category': random.choice(MERCHANT_CATEGORIES),
            'amount': round(random.uniform(50.0, 300.0), 2),
            'location': f"{fake.city()}, {country_a_name}",
            'country_code': country_a_code,
            'card_last_four': fake.credit_card_number()[-4:],
            'is_fraud': False,
            'fraud_reason': None
        }
        
        # Send first transaction
        self.send_transaction(first_transaction)
        logger.warning(f" FRAUD SCENARIO INITIATED - Impossible Travel for {user_id}")
        logger.info(f"   Step 1: Transaction in {country_a_name} at {first_transaction['timestamp']}")
        
        # Wait 2-5 seconds (simulating 2-5 minutes in accelerated time)
        time.sleep(random.uniform(2, 5))
        
        # Second transaction in country B (different from A)
        available_countries = [c for c in COUNTRIES if c[0] != country_a_code]
        country_b_code, country_b_name = random.choice(available_countries)
        
        second_transaction = {
            'transaction_id': str(uuid.uuid4()),
            'user_id': user_id,
            'timestamp': datetime.now().isoformat(),
            'merchant_category': random.choice(MERCHANT_CATEGORIES),
            'amount': round(random.uniform(50.0, 300.0), 2),
            'location': f"{fake.city()}, {country_b_name}",
            'country_code': country_b_code,
            'card_last_four': first_transaction['card_last_four'],  # Same card
            'is_fraud': True,
            'fraud_reason': 'IMPOSSIBLE_TRAVEL'
        }
        
        logger.info(f"   Step 2: Transaction in {country_b_name} at {second_transaction['timestamp']}")
        logger.warning(f"     FRAUD: Travel from {country_a_name} to {country_b_name} in <10 minutes!")
        
        return second_transaction
    
    def generate_high_value_fraud(self, user_id):
        """
        Generate high-value fraud scenario
        Transaction amount > $5000
        """
        country_code, country_name = random.choice(COUNTRIES)
        
        transaction = {
            'transaction_id': str(uuid.uuid4()),
            'user_id': user_id,
            'timestamp': datetime.now().isoformat(),
            'merchant_category': random.choice(['Electronics', 'Jewelry', 'Travel', 'Luxury Goods']),
            'amount': round(random.uniform(5000.0, 15000.0), 2),
            'location': f"{fake.city()}, {country_name}",
            'country_code': country_code,
            'card_last_four': fake.credit_card_number()[-4:],
            'is_fraud': True,
            'fraud_reason': 'HIGH_VALUE'
        }
        
        logger.warning(f" FRAUD SCENARIO - High Value Transaction")
        logger.warning(f"   User: {user_id} | Amount: ${transaction['amount']:,.2f} | Category: {transaction['merchant_category']}")
        
        return transaction
    
    def send_transaction(self, transaction):
        """Send transaction to Kafka topic"""
        try:
            future = self.producer.send(KAFKA_TOPIC, value=transaction)
            future.get(timeout=10)  # Wait for confirmation
            
            self.transaction_count += 1
            
            # Log transaction details
            if transaction.get('is_fraud', False):
                self.fraud_count += 1
                logger.info(f" FRAUD Transaction #{self.transaction_count} sent | "
                          f"User: {transaction['user_id']} | "
                          f"Amount: ${transaction['amount']:,.2f} | "
                          f"Reason: {transaction['fraud_reason']}")
            else:
                logger.info(f" Transaction #{self.transaction_count} sent | "
                          f"User: {transaction['user_id']} | "
                          f"Amount: ${transaction['amount']:,.2f} | "
                          f"Category: {transaction['merchant_category']} | "
                          f"Location: {transaction['location']}")
            
        except Exception as e:
            logger.error(f" Failed to send transaction: {e}")
    
    def run(self):
        """Main loop to generate and send transactions"""
        logger.info("=" * 80)
        logger.info(" Starting Transaction Generator")
        logger.info("=" * 80)
        logger.info(f"Fraud Probability: {FRAUD_PROBABILITY * 100}%")
        logger.info(f"Transaction Interval: {TRANSACTION_INTERVAL}s")
        logger.info(f"Active Users: {len(USERS)}")
        logger.info("=" * 80)
        
        try:
            while True:
                user_id = random.choice(USERS)
                
                # Determine if this should be a fraud transaction
                fraud_roll = random.random()
                
                if fraud_roll < FRAUD_PROBABILITY:
                    # Randomly choose fraud type
                    fraud_type = random.choice(['impossible_travel', 'high_value'])
                    
                    if fraud_type == 'impossible_travel':
                        # Impossible travel generates 2 transactions
                        transaction = self.generate_impossible_travel_fraud(user_id)
                    else:
                        # High value fraud
                        transaction = self.generate_high_value_fraud(user_id)
                    
                    self.send_transaction(transaction)
                else:
                    # Normal transaction
                    transaction = self.generate_normal_transaction(user_id)
                    self.send_transaction(transaction)
                
                # Display statistics every 50 transactions
                if self.transaction_count % 50 == 0:
                    fraud_rate = (self.fraud_count / self.transaction_count) * 100
                    logger.info("=" * 80)
                    logger.info(f" STATISTICS | Total: {self.transaction_count} | "
                              f"Fraud: {self.fraud_count} | "
                              f"Fraud Rate: {fraud_rate:.2f}%")
                    logger.info("=" * 80)
                
                time.sleep(TRANSACTION_INTERVAL)
                
        except KeyboardInterrupt:
            logger.info("\n" + "=" * 80)
            logger.info("  Transaction Generator stopped by user")
            logger.info(f" Final Statistics:")
            logger.info(f"   Total Transactions: {self.transaction_count}")
            logger.info(f"   Fraud Transactions: {self.fraud_count}")
            logger.info(f"   Fraud Rate: {(self.fraud_count / max(self.transaction_count, 1)) * 100:.2f}%")
            logger.info("=" * 80)
        finally:
            self.producer.close()


if __name__ == "__main__":
    generator = TransactionGenerator()
    generator.run()
