# Real-Time Retail Analytics Pipeline with Kafka, PySpark and PostgreSQL

## Overview

This project demonstrates an end-to-end real-time data engineering pipeline using Apache Kafka, PySpark Structured Streaming, PostgreSQL, Docker and WSL.

A Python producer generates simulated retail sales events and publishes them to a Kafka topic. PySpark consumes the events in real time, processes them through a Medallion Architecture (Bronze, Silver and Gold), and finally loads business-ready aggregates into PostgreSQL for analytical consumption.

The objective of this project is to demonstrate streaming ingestion, data transformation, aggregation and persistence using open-source data engineering technologies.

---

## Architecture

```mermaid
flowchart LR

    Producer[sales_producer.py]

    Kafka[Kafka Topic<br/>sales-events]

    Stream[PySpark Structured Streaming]

    Bronze[Bronze<br/>Parquet]

    Silver[Silver<br/>Parquet]

    Gold[Gold<br/>Parquet]

    PostgreSQL[(PostgreSQL)]

    Producer --> Kafka

    Kafka --> Stream

    Stream --> Bronze

    Bronze --> Silver

    Silver --> Gold

    Gold --> PostgreSQL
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

```mermaid
flowchart LR

    A[Sales Event Generated]

    B[sales_producer.py]

    C[Kafka<br/>sales-events]

    D[PySpark Structured Streaming]

    E[JSON Parsing]

    F[Business Rules]

    G[Bronze Layer]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
```
## Screenshots

The following screenshots illustrate the end-to-end execution of the pipeline, from event generation to analytical data delivery.

---

### Event Generation

The Python producer generates simulated retail sales transactions and continuously publishes them to the Kafka topic.

![Producer Output](images/producer.png)

**Highlights**

- Simulated retail sales events
- JSON message generation
- Kafka event publishing
- Continuous data stream

---

### Real-Time Streaming Consumption

PySpark Structured Streaming consumes events from Kafka in real time, parses JSON messages, and applies business rules.

![Streaming Consumer](images/streaming-consumer.png)

**Highlights**

- Kafka topic subscription
- Real-time event processing
- JSON parsing
- Structured DataFrame creation
- Business rule execution

---

### Bronze Layer

Raw events are persisted into the Bronze layer using Parquet format.

![Bronze Layer](images/bronze-layer.png)

**Purpose**

- Store streaming events
- Preserve event history
- Provide a replayable data source
- Enable downstream transformations

---

### Silver Layer Transformations

The Silver layer enriches and standardizes the data by applying business logic and data quality transformations.

![Silver Layer](images/silver-layer.png)

**Transformations**

- Sale type classification
- Date standardization
- Amount categorization
- Dataset simplification

Generated fields:

```text
sale_type
sale_date
amount_category
```

---

### Gold Layer Aggregations

Business-ready aggregates are generated from the Silver layer.

![Gold Layer](images/gold-layer.png)

**Business Metrics**

- Total sales by store
- Transaction counts
- High-value sales counts

Example metrics:

```text
store_id
total_sales
transaction_count
high_value_sales
```

---

### PostgreSQL Serving Layer

Gold aggregates are loaded into PostgreSQL using Spark JDBC and become available for reporting and analytical consumption.

![PostgreSQL Results](images/postgresql-results.png)

**Output Table**

```sql
store_sales
```

**Columns**

```sql
store_id
total_sales
transaction_count
high_value_sales
```

This layer represents the final analytical dataset produced by the pipeline.

---

### End-to-End Pipeline Validation

The project successfully demonstrates the complete data flow:

```text
Sales Event
        ↓
Kafka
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

Every stage of the pipeline was validated independently and as part of the complete end-to-end workflow.
---

# Medallion Architecture

```mermaid
flowchart LR

    B[Bronze Layer<br/>Raw Streaming Events]

    S[Silver Layer<br/>Business Enrichment]

    G[Gold Layer<br/>Business Aggregates]

    B --> S

    S --> G
```

---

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

The Gold layer is loaded into PostgreSQL using Spark JDBC.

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

### Data Flow

```mermaid
flowchart LR

    A[Gold Layer]

    B[load_gold_to_postgres.py]

    C[(PostgreSQL)]

    A --> B

    B --> C
```

### Purpose

Serve analytical data to reporting tools, dashboards and business users.

---

## Physical Infrastructure

```mermaid
flowchart TB

    subgraph Docker Containers

        K[Kafka Container]
        Z[Zookeeper Container]
        P[PostgreSQL Container]

    end

    subgraph WSL Ubuntu

        SP[sales_producer.py]

        KC[kafka_consumer.py]

        SS[silver_sales.py]

        GS[gold_sales.py]

        PG[load_gold_to_postgres.py]

    end

    subgraph Storage

        B[Bronze]
        S[Silver]
        G[Gold]

    end

    SP --> K

    K --> KC

    KC --> B

    B --> SS

    SS --> S

    S --> GS

    GS --> G

    G --> PG

    PG --> P
```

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
# How to Run the Project

## Prerequisites

Before running this project, make sure the following software is installed:

- Docker Desktop
- Ubuntu WSL2
- Python 3
- Apache Spark (PySpark)
- Git

---

# 1. Start Infrastructure

Navigate to the Docker folder:

```bash
cd docker
```

Start all containers:

```bash
docker compose up -d
```

Verify containers are running:

```bash
docker ps
```

Expected containers:

```text
kafka
zookeeper
postgres
```

---

# 2. Activate Python Environment

Open Ubuntu WSL and navigate to the project directory:

```bash
cd "/mnt/d/Projects Azure/KafkaStreamingRetail"
```

Activate the virtual environment:

```bash
source venv_linux/bin/activate
```

Expected prompt:

```text
(venv_linux)
```

---

# 3. Start Streaming Consumer

Open a terminal and run:

```bash
python kafka_consumer.py
```

The consumer will:

- Connect to Kafka
- Parse JSON events
- Apply business rules
- Persist data into the Bronze layer

---

# 4. Generate Sales Events

Open a second terminal.

Activate the environment again:

```bash
source venv_linux/bin/activate
```

Run the producer:

```bash
python sales_producer.py
```

The producer continuously generates simulated retail sales transactions and publishes them to the Kafka topic.

Example output:

```text
Sent:
{
  "sale_id": 25,
  "product_id": 42,
  "store_id": 3,
  "quantity": 2,
  "unit_price": 350.75,
  "total_amount": 701.50
}
```

---

# 5. Generate Silver Layer

Execute:

```bash
python silver_sales.py
```

This step:

- Reads Bronze data
- Enriches records
- Creates business classifications
- Generates the Silver layer

Additional fields:

```text
sale_date
amount_category
```

---

# 6. Generate Gold Layer

Execute:

```bash
python gold_sales.py
```

This step:

- Reads Silver data
- Aggregates transactions by store
- Generates business-ready metrics

Output metrics:

```text
total_sales
transaction_count
high_value_sales
```

---

# 7. Load Gold Data into PostgreSQL

Execute:

```bash
python load_gold_to_postgres.py
```

This step loads aggregated business data into PostgreSQL using Spark JDBC.

Expected output:

```text
Data loaded to PostgreSQL
```

---

# 8. Validate PostgreSQL Data

Connect to PostgreSQL:

```bash
docker exec -it postgres psql -U postgres -d retaildb
```

Query the results:

```sql
SELECT * FROM store_sales;
```

Expected output:

```text
 store_id
 total_sales
 transaction_count
 high_value_sales
```

Exit PostgreSQL:

```sql
\q
```

---

# Complete Workflow

```text
1. Start Docker Containers

docker compose up -d

2. Start Consumer

python kafka_consumer.py

3. Start Producer

python sales_producer.py

4. Generate Silver Layer

python silver_sales.py

5. Generate Gold Layer

python gold_sales.py

6. Load PostgreSQL

python load_gold_to_postgres.py

7. Validate Results

SELECT * FROM store_sales;
```

---

# Stop the Environment

Stop Spark applications:

```text
Ctrl + C
```

Stop Docker containers:

```bash
docker compose down
```

---

# Output Artifacts

The pipeline generates the following datasets:

```text
data/

├── bronze/
│   └── sales/
│
├── silver/
│   └── sales/
│
└── gold/
    └── store_sales/
```

Final serving layer:

```text
PostgreSQL

└── store_sales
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
