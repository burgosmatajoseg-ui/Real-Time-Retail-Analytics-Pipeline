# Real-Time Retail Analytics Pipeline with Kafka, PySpark and PostgreSQL

## Overview

This project demonstrates an end-to-end real-time data engineering pipeline using Apache Kafka, PySpark Structured Streaming, PostgreSQL, Docker and WSL.

A Python producer generates simulated retail sales events and publishes them to a Kafka topic. PySpark consumes the events in real time, processes them through a Medallion Architecture (Bronze, Silver and Gold), and finally loads business-ready aggregates into PostgreSQL for analytical consumption.

The objective of this project is to demonstrate streaming ingestion, data transformation, aggregation and persistence using open-source data engineering technologies.

---

## Architecture

```mermaid
flowchart TD

    A[sales_producer.py] --> B[Kafka Topic<br/>sales-events]

    B --> C[kafka_consumer.py<br/>PySpark Structured Streaming]

    C --> D[Bronze Layer<br/>Parquet]

    D --> E[silver_sales.py]

    E --> F[Silver Layer<br/>Parquet]

    F --> G[gold_sales.py]

    G --> H[Gold Layer<br/>Parquet]

    H --> I[load_gold_to_postgres.py]

    I --> J[(PostgreSQL)]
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

- Parquet
- PostgreSQL

### Infrastructure

- Docker Desktop
- Docker Compose
- Ubuntu WSL2

### Language

- Python

---

## Business Scenario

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

## Data Flow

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

The Bronze layer stores streaming events consumed from Kafka with minimal transformations.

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

### Sale Type Classification

```text
total_amount >= 1000
        ↓
HIGH_VALUE

total_amount < 1000
        ↓
REGULAR
```

### Storage Format

```text
Parquet
```

---

## Silver Layer

The Silver layer cleans, enriches and standardizes Bronze data.

### Transformations

#### Sale Date

The original timestamp is transformed into a business-friendly date field:

```text
timestamp
    ↓
sale_date
```

#### Amount Category

```text
0 - 499.99
    ↓
SMALL

500 - 999.99
    ↓
MEDIUM

1000+
    ↓
LARGE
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

### Purpose

Provide business-ready datasets with additional classifications and simplified structures for downstream consumption.

---

## Gold Layer

The Gold layer contains aggregated business metrics.

### Aggregation Logic

Sales are grouped by:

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

### Purpose

Provide summarized datasets optimized for reporting and business analysis.

---

## PostgreSQL Serving Layer

Gold aggregates are loaded into PostgreSQL using Spark JDBC.

### Target Table

```sql
store_sales
```

### Columns

```sql
store_id
total_sales
transaction_count
high_value_sales
```

### Purpose

Serve analytical data to reporting tools, dashboards and business users.

---

## Project Structure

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
├── sales_producer.py
│
├── kafka_consumer.py
│
├── silver_sales.py
│
├── gold_sales.py
│
├── load_gold_to_postgres.py
│
└── README.md
```

---

## Key Features

✅ Real-time event generation

✅ Apache Kafka event streaming

✅ PySpark Structured Streaming

✅ Medallion Architecture implementation

✅ Bronze, Silver and Gold layers

✅ Business rule classification

✅ Data aggregation

✅ PostgreSQL integration via JDBC

✅ Dockerized infrastructure

✅ Linux-based development environment using WSL2

---

## Skills Demonstrated

- Data Engineering
- Event-Driven Architectures
- Apache Kafka
- Kafka Topics
- Python Producers
- Apache Spark
- PySpark Structured Streaming
- Streaming Data Processing
- Medallion Architecture
- Bronze, Silver and Gold Layers
- Parquet Data Storage
- Data Transformation
- Data Aggregation
- JDBC Integration
- PostgreSQL
- Docker
- WSL2
- End-to-End Data Pipelines

---

## Key Learning

One of the main objectives of this project was understanding that Medallion Architecture is a data engineering pattern rather than a Microsoft Fabric-specific feature.

The same Bronze, Silver and Gold concepts were implemented using Kafka, Spark, Parquet and PostgreSQL outside the Microsoft Fabric ecosystem.

This project helped reinforce core data engineering concepts such as streaming ingestion, real-time processing, transformation layers, aggregation strategies and serving-layer design.

---

## Future Improvements

- Incremental Gold processing
- Partitioned Parquet storage
- Automated PostgreSQL refresh
- Power BI integration
- Apache Airflow orchestration
- Delta Lake implementation
- CI/CD deployment pipeline
- Cloud deployment on Azure

---

## Author

**Jose Burgos**

Data Engineering Portfolio Project

**Real-Time Retail Analytics Pipeline with Kafka, PySpark and PostgreSQL**
