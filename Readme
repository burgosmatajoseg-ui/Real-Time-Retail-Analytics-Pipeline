# Real-Time Retail Analytics Pipeline

## Project Overview

This project demonstrates an end-to-end real-time data engineering pipeline using Apache Kafka, PySpark Structured Streaming, PostgreSQL, Docker, and WSL.

Retail sales events are generated continuously, streamed through Kafka, processed with PySpark, organized using a Medallion Architecture (Bronze, Silver, Gold), and finally loaded into PostgreSQL for analytical consumption.

The goal of this project is to showcase real-time data ingestion, transformation, aggregation, and persistence using open-source data engineering technologies.

---

## Architecture

```text
Sales Producer
      │
      ▼
Kafka Topic (sales-events)
      │
      ▼
PySpark Structured Streaming
      │
      ▼
Bronze Layer (Parquet)
      │
      ▼
Silver Layer (Parquet)
      │
      ▼
Gold Layer (Parquet)
      │
      ▼
PostgreSQL
```

---

## Technology Stack

### Streaming

- Apache Kafka
- Kafka Topics
- Python Producer

### Processing

- Apache Spark
- PySpark Structured Streaming

### Storage

- Parquet Files
- PostgreSQL

### Infrastructure

- Docker Desktop
- Docker Compose
- Ubuntu WSL2

### Language

- Python

---

# Business Scenario

A retail company generates sales transactions continuously.

Each transaction contains:

```json
{
  "sale_id": 101,
  "product_id": 45,
  "store_id": 3,
  "quantity": 2,
  "unit_price": 500.00,
  "total_amount": 1000.00,
  "timestamp": "2026-12-08T10:15:00"
}
```

The objective is to process these events in real time and transform them into business-ready analytical datasets.

---

# Data Flow

```text
Producer
    ↓
Kafka Topic
    ↓
PySpark Streaming
    ↓
Bronze Layer
    ↓
Silver Layer
    ↓
Gold Layer
    ↓
PostgreSQL
```

---

# Medallion Architecture

## Bronze Layer

Purpose:

Store streaming data with minimal transformations.

### Columns

```text
sale_id
product_id
store_id
quantity
unit_price
total_amount
timestamp
sale_type
```

### Storage Format

```text
Parquet
```

---

## Silver Layer

Purpose:

Clean, enrich, and standardize Bronze data.

### Transformations

#### Sale Type Classification

```text
total_amount >= 1000
    → HIGH_VALUE

total_amount < 1000
    → REGULAR
```

#### Amount Category Classification

```text
0 - 499.99
    → SMALL

500 - 999.99
    → MEDIUM

1000+
    → LARGE
```

#### Additional Fields

```text
sale_date
amount_category
```

### Silver Schema

```text
sale_id
store_id
total_amount
sale_type
sale_date
amount_category
```

---

## Gold Layer

Purpose:

Generate business metrics and aggregated datasets.

### Aggregation Logic

Group sales by:

```text
store_id
```

### Metrics

```text
total_sales
transaction_count
high_value_sales
```

### Example Output

| store_id | total_sales | transaction_count | high_value_sales |
|----------|-------------|------------------|------------------|
| 1 | 720.92 | 2 | 0 |
| 4 | 3416.18 | 2 | 2 |
| 6 | 2302.52 | 3 | 1 |

---

# PostgreSQL Serving Layer

Gold data is loaded into PostgreSQL using Spark JDBC.

### Target Table

```sql
store_sales
```

### Structure

```sql
store_id
total_sales
transaction_count
high_value_sales
```

This layer can be consumed by reporting and BI tools.

---

# Project Structure

```text
KafkaStreamingRetail
│
├── docker
│   └── compose.yml
│
├── data
│   ├── bronze
│   ├── silver
│   └── gold
│
├── producer
│   └── sales_producer.py
│
├── spark
│   ├── kafka_consumer.py
│   ├── silver_sales.py
│   ├── gold_sales.py
│   └── load_gold_to_postgres.py
│
└── README.md
```

---

# Key Features

✅ Real-time event ingestion

✅ Apache Kafka integration

✅ PySpark Structured Streaming

✅ Medallion Architecture

✅ Bronze, Silver and Gold layers

✅ Business rule implementation

✅ Data aggregation

✅ PostgreSQL integration via JDBC

✅ Dockerized deployment

✅ Linux (WSL) development environment

---

# Skills Demonstrated

- Data Engineering
- Apache Kafka
- Apache Spark
- PySpark Structured Streaming
- Medallion Architecture
- Data Lake Concepts
- Data Transformation
- Data Aggregation
- JDBC Integration
- PostgreSQL
- Docker
- Linux (WSL)
- Python

---

# What I Learned

Through this project I gained hands-on experience with:

- Event-driven architectures
- Kafka producers and consumers
- Structured Streaming using PySpark
- Real-time data processing
- Medallion Architecture implementation outside Microsoft Fabric
- Data storage using Parquet
- Loading analytical datasets into PostgreSQL
- Building complete end-to-end data pipelines

---

# Future Improvements

- Incremental Gold processing
- Partitioned Parquet storage
- PostgreSQL automatic refresh
- Power BI integration
- Airflow orchestration
- Dockerized Spark jobs
- Delta Lake implementation
- CI/CD pipeline deployment

---

# Author

**Jose Burgos**

Data Engineer Portfolio Project

Real-Time Retail Analytics Pipeline
