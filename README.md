# FinTech Fraud Detection Pipeline

## Real-Time Fraud Detection using Lambda Architecture

[![Python](https://img.shields.io/badge/Python-3.11-blue.svg)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.5.0-black.svg)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-orange.svg)](https://spark.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.0-blue.svg)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue.svg)](https://www.postgresql.org/)

---

## 📋 Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Tech Stack Justification](#tech-stack-justification)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Monitoring & Verification](#monitoring--verification)
- [Project Structure](#project-structure)
- [Fraud Detection Logic](#fraud-detection-logic)
- [Reports & Analytics](#reports--analytics)
- [Troubleshooting](#troubleshooting)
- [Performance Metrics](#performance-metrics)
- [Future Enhancements](#future-enhancements)

---

## 🎯 Project Overview

An **end-to-end Lambda architecture** data pipeline that detects fraudulent credit card transactions in real-time using stream processing and generates daily reconciliation reports using batch processing.

### Key Features

✅ **Real-Time Fraud Detection**: Processes transactions as they arrive (< 1 second latency)  
✅ **Dual Fraud Detection**:

- High-Value Fraud (Transactions > $5000)
- Impossible Travel Fraud (Same user, different countries within 10 minutes)  
  ✅ **Automated ETL Pipeline**: Runs every 6 hours to move validated data to Data Warehouse  
  ✅ **Daily Reconciliation**: Compares Total Ingress vs Validated Amount  
  ✅ **Fraud Analytics**: Generates insights by merchant category  
  ✅ **Production-Ready**: Containerized microservices with fault tolerance

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     LAMBDA ARCHITECTURE                          │
└─────────────────────────────────────────────────────────────────┘

                    SPEED LAYER (Real-Time)
┌─────────────────────────────────────────────────────────────────┐
│  Transaction Generator  →  Kafka  →  Spark Streaming            │
│  (Python Producer)         Topics      (Fraud Detection)         │
│                                              ↓                   │
│                                        PostgreSQL                │
│                                     (fraud_alerts table)         │
└─────────────────────────────────────────────────────────────────┘

                    BATCH LAYER (Historical)
┌─────────────────────────────────────────────────────────────────┐
│                    Apache Airflow Orchestration                  │
│                                                                   │
│  ETL Pipeline (Every 6 hours)       Reconciliation (Daily)      │
│  ├─ Extract unprocessed txns       ├─ Generate reports          │
│  ├─ Transform & validate           ├─ Fraud analytics           │
│  ├─ Load to Data Warehouse         ├─ Export CSV files          │
│  └─ Mark as processed               └─ Executive summary         │
│                                                                   │
│  Output: Parquet Files (Data Warehouse) + PostgreSQL            │
└─────────────────────────────────────────────────────────────────┘

                    SERVING LAYER
┌─────────────────────────────────────────────────────────────────┐
│  PostgreSQL Database (ACID Transactions)                         │
│  ├─ transactions (raw ingestion)                                │
│  ├─ fraud_alerts (real-time detections)                         │
│  ├─ validated_transactions (clean data)                         │
│  ├─ reconciliation_reports (daily summaries)                    │
│  └─ fraud_analytics_merchant (insights)                         │
│                                                                   │
│  Parquet Data Warehouse (Columnar Storage)                      │
│  └─ /reports/warehouse/validated_transactions_*.parquet         │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🔧 Tech Stack Justification

### Why Apache Kafka?

- ✅ **High Throughput**: Handles millions of events/second
- ✅ **Durability**: Fault-tolerant message persistence
- ✅ **Decoupling**: Separates data producers from consumers
- ✅ **Real-Time**: Sub-millisecond latency for fraud detection
- ✅ **Industry Standard**: Used by Netflix, Uber, LinkedIn for real-time pipelines

### Why Apache Spark Structured Streaming?

- ✅ **Stateful Processing**: Tracks user transaction history for impossible travel detection
- ✅ **Exactly-Once Semantics**: No duplicate fraud alerts
- ✅ **Scalability**: Can process millions of transactions/second with more workers
- ✅ **Window Operations**: Perfect for time-based fraud detection (10-minute windows)
- ✅ **Unified Batch & Stream**: Same API for both processing modes

### Why Apache Airflow?

- ✅ **DAG Orchestration**: Visual workflow management
- ✅ **Scheduling**: Cron-based scheduling (every 6 hours, daily)
- ✅ **Monitoring**: Built-in UI for pipeline monitoring
- ✅ **Retry Logic**: Automatic retries on failures
- ✅ **Industry Standard**: Used by Airbnb, Lyft, Adobe for ETL orchestration

### Why PostgreSQL?

- ✅ **ACID Compliance**: Ensures data consistency for financial transactions
- ✅ **Complex Queries**: Supports window functions, CTEs for fraud analytics
- ✅ **JSON Support**: Stores fraud details in JSONB format
- ✅ **Indexing**: Fast lookups for fraud detection (B-tree, GIN indexes)
- ✅ **Reliability**: Battle-tested for transactional workloads

### Why Parquet for Data Warehouse?

- ✅ **Columnar Storage**: 10x compression vs CSV
- ✅ **Query Performance**: Faster analytical queries (only read needed columns)
- ✅ **Schema Evolution**: Add columns without rewriting all data
- ✅ **Integration**: Works seamlessly with Spark, Pandas, AWS Athena
- ✅ **Cost-Effective**: Reduces storage costs significantly

---

## 📋 Prerequisites

### System Requirements

- **OS**: Windows 10/11, macOS, or Linux
- **RAM**: Minimum 8GB (16GB recommended)
- **Disk Space**: 10GB free space
- **CPU**: 4+ cores recommended

### Software Requirements

- **Docker Desktop**: [Download here](https://www.docker.com/products/docker-desktop)
- **Docker Compose**: v2.0+ (included with Docker Desktop)
- **VS Code**: [Download here](https://code.visualstudio.com/)
- **Git**: [Download here](https://git-scm.com/)

---

## 🚀 Quick Start

### Step 1: Clone/Create Project Structure

```bash
# Create project directory
mkdir fintech-fraud-detection
cd fintech-fraud-detection

# Create folder structure
mkdir -p kafka-producer
mkdir -p spark-streaming
mkdir -p airflow/dags
mkdir -p airflow/scripts
mkdir -p database
mkdir -p reports/warehouse

# Create placeholder files
touch kafka-producer/{Dockerfile,requirements.txt,transaction_generator.py}
touch spark-streaming/{Dockerfile,requirements.txt,fraud_detector.py}
touch airflow/{Dockerfile,requirements.txt}
touch airflow/dags/{fraud_etl_dag.py,reconciliation_dag.py}
touch airflow/scripts/{etl_processor.py,report_generator.py}
touch database/init.sql
touch docker-compose.yml
touch README.md
```

### Step 2: Start Docker Services

```bash
# Start all services (first time - will take 5-10 minutes)
docker-compose up -d

# Check if all containers are running
docker-compose ps

# Expected output:
# NAME                      STATUS
# airflow-db                Up
# airflow-scheduler         Up
# airflow-webserver         Up
# fraud-detector            Up
# kafka                     Up
# postgres                  Up
# spark-master              Up
# spark-worker              Up
# transaction-generator     Up
# zookeeper                 Up
```

### Step 3: Verify Services

#### 1. Check Kafka is Running

```bash
# View Kafka logs
docker logs kafka

# Should see: "Kafka Server started"
```

#### 2. Check PostgreSQL is Running

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U fraud_admin -d fraud_detection

# Check tables exist
\dt fraud_system.*

# Expected output:
# fraud_system.fraud_alerts
# fraud_system.transactions
# fraud_system.validated_transactions
# fraud_system.reconciliation_reports
# fraud_system.fraud_analytics_merchant
# fraud_system.user_location_history

# Exit
\q
```

#### 3. Check Transaction Generator

```bash
# View transaction generator logs
docker logs transaction-generator -f

# Should see:
# ✅ Transaction #1 sent | User: USER_0042 | Amount: $156.89
# ✅ Transaction #2 sent | User: USER_0015 | Amount: $45.20
# 🚨 FRAUD SCENARIO - High Value Transaction

# Press Ctrl+C to stop viewing logs
```

#### 4. Check Spark Fraud Detector

```bash
# View fraud detector logs
docker logs fraud-detector -f

# Should see:
# ✅ Batch 1: Wrote 50 transactions to database
# 🚨 Batch 2: FRAUD DETECTED - 3 fraudulent transactions!
#    - HIGH_VALUE (CRITICAL): 2 cases
#    - IMPOSSIBLE_TRAVEL (CRITICAL): 1 cases
```

#### 5. Check Airflow UI

```bash
# Open browser and go to:
http://localhost:8081

# Login credentials:
# Username: admin
# Password: admin

# You should see 2 DAGs:
# 1. fraud_etl_pipeline (runs every 6 hours)
# 2. fraud_reconciliation_reports (runs daily at midnight)
```

---

## 📊 Monitoring & Verification

### Access Points

| Service             | URL                   | Credentials                    |
| ------------------- | --------------------- | ------------------------------ |
| **Airflow UI**      | http://localhost:8081 | admin / admin                  |
| **Spark Master UI** | http://localhost:8080 | -                              |
| **PostgreSQL**      | localhost:5432        | fraud_admin / fraud_secure_123 |

### Real-Time Transaction Monitoring

```bash
# Watch transactions being processed
docker logs transaction-generator -f

# Watch fraud detection in action
docker logs fraud-detector -f

# Check database for fraud alerts
docker exec -it postgres psql -U fraud_admin -d fraud_detection -c \
"SELECT fraud_type, severity, COUNT(*)
FROM fraud_system.fraud_alerts
GROUP BY fraud_type, severity;"
```

### Check Data in PostgreSQL

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U fraud_admin -d fraud_detection

# Total transactions
SELECT COUNT(*), SUM(amount) FROM fraud_system.transactions;

# Fraud alerts by type
SELECT fraud_type, COUNT(*), SUM(amount)
FROM fraud_system.fraud_alerts
GROUP BY fraud_type;

# Recent fraud alerts
SELECT
    transaction_id,
    user_id,
    fraud_type,
    amount,
    severity,
    detected_at
FROM fraud_system.fraud_alerts
ORDER BY detected_at DESC
LIMIT 10;

# Validated transactions
SELECT COUNT(*), SUM(amount)
FROM fraud_system.validated_transactions;
```

### Manual Airflow DAG Triggers

```bash
# Trigger ETL pipeline manually (don't wait 6 hours)
# Go to Airflow UI → DAGs → fraud_etl_pipeline → Play button

# Trigger reconciliation report manually
# Go to Airflow UI → DAGs → fraud_reconciliation_reports → Play button
```

### View Generated Reports

```bash
# List all generated reports
docker exec airflow-webserver ls -lh /opt/airflow/reports/

# View executive summary
docker exec airflow-webserver cat /opt/airflow/reports/executive_summary_*.txt

# View reconciliation CSV
docker exec airflow-webserver cat /opt/airflow/reports/reconciliation_report_*.csv

# Copy reports to local machine
docker cp airflow-webserver:/opt/airflow/reports ./local-reports
```

---

## 📁 Project Structure

```
fintech-fraud-detection/
├── docker-compose.yml              # Orchestrates all services
├── README.md                       # This file
│
├── database/
│   └── init.sql                    # PostgreSQL schema initialization
│
├── kafka-producer/
│   ├── Dockerfile                  # Transaction generator container
│   ├── requirements.txt            # Python dependencies
│   └── transaction_generator.py   # Produces transactions to Kafka
│
├── spark-streaming/
│   ├── Dockerfile                  # Spark streaming container
│   ├── requirements.txt            # PySpark dependencies
│   └── fraud_detector.py           # Real-time fraud detection logic
│
├── airflow/
│   ├── Dockerfile                  # Airflow container
│   ├── requirements.txt            # Airflow dependencies
│   │
│   ├── dags/
│   │   ├── fraud_etl_dag.py        # ETL pipeline (every 6 hours)
│   │   └── reconciliation_dag.py  # Daily reports
│   │
│   └── scripts/
│       ├── etl_processor.py        # ETL logic
│       └── report_generator.py     # Report generation logic
│
└── reports/                         # Generated reports
    ├── warehouse/                   # Parquet data warehouse
    │   └── validated_transactions_*.parquet
    ├── reconciliation_report_*.csv
    ├── fraud_analytics_*.csv
    └── executive_summary_*.txt
```

---

## 🔍 Fraud Detection Logic

### 1. High-Value Fraud Detection

```python
# Rule: Transaction amount > $5000
if transaction.amount > 5000:
    severity = "CRITICAL" if amount > 10000 else "HIGH"
    flag_as_fraud(transaction, "HIGH_VALUE", severity)
```

**Example:**

```
Transaction: USER_0042 purchases $8,500 worth of Electronics
→ 🚨 HIGH_VALUE FRAUD (HIGH severity)
→ Immediately written to fraud_alerts table
```

### 2. Impossible Travel Fraud Detection

```python
# Rule: Same user, different countries within 10 minutes
for each_transaction:
    previous_transaction = get_user_last_transaction(user_id)
    time_diff = current_time - previous_time

    if (current_country != previous_country) and (time_diff < 10_minutes):
        flag_as_fraud(transaction, "IMPOSSIBLE_TRAVEL", "CRITICAL")
```

**Example:**

```
10:30:15 - USER_0089 transacts $150 in United States
10:35:20 - USER_0089 transacts $200 in Japan (5 minutes later)
→ 🚨 IMPOSSIBLE_TRAVEL FRAUD (CRITICAL)
→ Details stored in JSONB: {previous_country, current_country, time_diff_minutes}
```

### Event Time vs Processing Time

**Event Time**: Timestamp when transaction occurred (from transaction data)  
**Processing Time**: Timestamp when Spark processes the event (system time)

**Handling Strategy:**

- ✅ Use **Event Time** for fraud detection windows (watermarking)
- ✅ Allow 5-minute watermark for late-arriving events
- ✅ Track both in database (timestamp vs detected_at)
- ✅ Ensures fraud detection even if events arrive out-of-order

```python
# In fraud_detector.py
.withWatermark("timestamp", "5 minutes")  # Allow 5-min late data
```

---

## 📈 Reports & Analytics

### 1. Reconciliation Report (Daily)

**Purpose**: Compare Total Ingress Amount vs Validated Amount

```
Total Ingress:     $1,245,678.50  (1,247 transactions)
Validated Amount:  $1,189,234.75  (1,215 transactions)
Fraud Amount:      $56,443.75     (32 transactions)
Status:            BALANCED ✅
```

### 2. Fraud Analytics by Merchant Category

| Category     | Fraud Count | Total Amount | Affected Users |
| ------------ | ----------- | ------------ | -------------- |
| Electronics  | 15          | $89,234.50   | 12             |
| Jewelry      | 8           | $45,678.90   | 7              |
| Travel       | 5           | $34,567.20   | 5              |
| Luxury Goods | 4           | $28,443.75   | 4              |

### 3. Executive Summary

Auto-generated text report with:

- Transaction volume
- Fraud detection rate
- Amount blocked
- System status
- Links to detailed CSV reports

---

## 🐛 Troubleshooting

### Issue 1: Containers Not Starting

```bash
# Check Docker daemon is running
docker info

# Check logs for specific container
docker logs <container-name>

# Restart specific service
docker-compose restart <service-name>

# Restart everything
docker-compose down
docker-compose up -d
```

### Issue 2: Kafka Connection Errors

```bash
# Check if Kafka is ready
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Create topic manually if needed
docker exec kafka kafka-topics --create \
  --topic transactions \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

### Issue 3: PostgreSQL Connection Errors

```bash
# Check PostgreSQL is accepting connections
docker exec postgres pg_isready -U fraud_admin

# Reset database (WARNING: Deletes all data)
docker-compose down -v
docker-compose up -d
```

### Issue 4: Airflow DAGs Not Appearing

```bash
# Check Airflow scheduler logs
docker logs airflow-scheduler

# Manually trigger DAG refresh
docker exec airflow-webserver airflow dags list

# Check for Python errors in DAG files
docker exec airflow-webserver python /opt/airflow/dags/fraud_etl_dag.py
```

### Issue 5: Spark Streaming Errors

```bash
# Check Spark master status
curl http://localhost:8080

# View Spark application logs
docker logs fraud-detector

# Check checkpoint directory
docker exec fraud-detector ls -la /tmp/checkpoint/
```

### Issue 6: Out of Memory

```bash
# Increase Docker memory allocation
# Docker Desktop → Settings → Resources → Memory: 8GB minimum

# Or reduce Spark worker memory in docker-compose.yml
SPARK_WORKER_MEMORY=1G  # Instead of 2G
```

---

## 📊 Performance Metrics

### Expected Performance

| Metric                              | Value                 |
| ----------------------------------- | --------------------- |
| **Transaction Ingestion Rate**      | 2 transactions/second |
| **Fraud Detection Latency**         | < 1 second            |
| **ETL Processing Time (1000 txns)** | ~30 seconds           |
| **Report Generation Time**          | ~5 seconds            |
| **Data Warehouse Write**            | ~2 seconds            |

### Monitoring Queries

```sql
-- Transactions per minute (last hour)
SELECT
    DATE_TRUNC('minute', ingested_at) as minute,
    COUNT(*) as txn_count
FROM fraud_system.transactions
WHERE ingested_at > NOW() - INTERVAL '1 hour'
GROUP BY 1
ORDER BY 1 DESC;

-- Fraud detection rate
SELECT
    COUNT(*) FILTER (WHERE transaction_id IN (
        SELECT transaction_id FROM fraud_system.fraud_alerts
    ))::FLOAT / COUNT(*) * 100 as fraud_rate_percent
FROM fraud_system.transactions;

-- Average processing time
SELECT
    AVG(EXTRACT(EPOCH FROM (ingested_at - timestamp))) as avg_lag_seconds
FROM fraud_system.transactions;
```

---

## 🔐 Data Privacy & Ethics

### Privacy Implications

**Scenario**: Digital wallet fraud detection involves processing sensitive financial data including:

- User IDs and transaction patterns
- Location data (country codes)
- Merchant information
- Transaction amounts

### Ethical Considerations

1. **Data Minimization**

   - Only collect necessary fields (no SSN, full card numbers)
   - Store only last 4 digits of card numbers
   - Anonymize user IDs (USER_0001 vs real names)

2. **Purpose Limitation**

   - Data used ONLY for fraud detection
   - Not used for marketing or profiling
   - Not sold to third parties

3. **Security Measures**

   - Encrypted database connections (TLS)
   - ACID transactions prevent data corruption
   - Role-based access control (fraud_admin user)
   - Audit logs for all data access

4. **Retention Policy**

   - Raw transactions: 90 days
   - Fraud alerts: 7 years (regulatory compliance)
   - Aggregated analytics: Indefinite (anonymized)

5. **User Rights**
   - Right to access their fraud alerts
   - Right to dispute false positives
   - Right to deletion (GDPR compliance)

### Data Governance Framework

```
┌─────────────────────────────────────────────────────────┐
│                   DATA GOVERNANCE                        │
├─────────────────────────────────────────────────────────┤
│  Classification    │ Sensitivity │ Retention │ Access   │
├────────────────────┼─────────────┼───────────┼──────────┤
│  Transaction Data  │ HIGH        │ 90 days   │ Fraud DB │
│  Fraud Alerts      │ CRITICAL    │ 7 years   │ Audit    │
│  User Patterns     │ MEDIUM      │ 30 days   │ Analytics│
│  Aggregated Stats  │ LOW         │ Indefinite│ Public   │
└─────────────────────────────────────────────────────────┘
```

### Compliance

- ✅ **GDPR**: Right to deletion, data minimization
- ✅ **PCI-DSS**: No full card numbers stored
- ✅ **SOC 2**: Audit logs, access controls
- ✅ **CCPA**: User data access requests

---

## 🚀 Future Enhancements

### Short-Term (Next Sprint)

- [ ] Add machine learning fraud models (Random Forest, XGBoost)
- [ ] Implement real-time dashboards (Grafana + Prometheus)
- [ ] Add email alerts for critical fraud
- [ ] Implement rate limiting per user
- [ ] Add geolocation validation

### Medium-Term (Next Month)

- [ ] Deploy to AWS (ECS Fargate, MSK, RDS)
- [ ] Add Kubernetes orchestration
- [ ] Implement A/B testing for fraud rules
- [ ] Add behavioral analytics (user spending patterns)
- [ ] Implement data versioning (lakeFS)

### Long-Term (Next Quarter)

- [ ] Multi-region deployment
- [ ] Real-time model retraining
- [ ] Advanced analytics (cohort analysis, churn prediction)
- [ ] GraphQL API for fraud queries
- [ ] Mobile app for fraud alerts

---

## 📝 Testing Instructions

### Unit Tests

```bash
# Test transaction generator
cd kafka-producer
python -m pytest tests/

# Test fraud detector logic
cd spark-streaming
python -m pytest tests/
```

### Integration Tests

```bash
# Generate test transactions
docker exec transaction-generator python transaction_generator.py --test-mode

# Verify fraud detection
docker exec -it postgres psql -U fraud_admin -d fraud_detection -c \
"SELECT COUNT(*) FROM fraud_system.fraud_alerts WHERE detected_at > NOW() - INTERVAL '5 minutes';"
```

### Load Testing

```bash
# Increase transaction rate (10 txns/sec)
# Edit transaction_generator.py: TRANSACTION_INTERVAL = 0.1

# Monitor Kafka lag
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group fraud-detector --describe
```

---

## 🎓 Learning Outcomes Achieved

✅ **Lambda Architecture**: Implemented speed layer (Spark) + batch layer (Airflow)  
✅ **Stream Processing**: Real-time fraud detection with stateful operations  
✅ **Data Orchestration**: Automated ETL with Airflow DAGs  
✅ **Data Governance**: Privacy-aware design with retention policies  
✅ **Production Deployment**: Containerized microservices with Docker  
✅ **Analytics**: Generated business insights from fraud data

---

## 👥 Contributors

**Chanuka** - Full Stack Data Engineer  
University of [Your University] - Final Year Project  
Contact: [Your Email]

---

## 📄 License

This project is developed for academic purposes as part of the Applied Big Data Engineering course (EC8207).

---

## 🙏 Acknowledgments

- Apache Software Foundation (Kafka, Spark, Airflow)
- PostgreSQL Global Development Group
- Docker Inc.

---

## 📞 Support

For issues or questions:

1. Check [Troubleshooting](#troubleshooting) section
2. View logs: `docker logs <container-name>`
3. Raise an issue on GitHub (if applicable)

---

**Built with ❤️ using Lambda Architecture**
