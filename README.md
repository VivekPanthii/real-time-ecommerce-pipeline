# E-commerce Real-Time Streaming Analytics Pipeline

A comprehensive real-time data pipeline for e-commerce analytics built with Kafka, Spark Structured Streaming, Delta Lake, and Streamlit.

## 📋 Table of Contents
- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Usage](#usage)
- [Data Schema](#data-schema)
- [Pipeline Layers](#pipeline-layers)
- [Future Enhancements](#future-enhancements)

## 🎯 Overview

This project implements a medallion architecture (Bronze-Silver-Gold) for processing real-time e-commerce event data. It generates synthetic user behavior data, streams it through Kafka, processes it with Spark Structured Streaming, and visualizes insights in real-time using Streamlit.

## 🏗️ Architecture

```
Data Generation (run.py)
    ↓
Kafka Topics (click_event, purchase_event, payment_event, shipment_event)
    ↓
Bronze Layer (Raw Data Ingestion → Delta Lake)
    ↓
Silver Layer (Data Transformation → Delta Lake)
    ↓
Gold Layer (Business Analytics → Delta Lake)
    ↓
Streamlit Dashboard (Real-time Visualization)
```

## ✨ Features

- **Real-time Data Generation**: Synthetic e-commerce events including clicks, purchases, payments, and shipments
- **Event Streaming**: Multi-topic Kafka architecture for different event types
- **Medallion Architecture**: Bronze (raw) → Silver (cleaned) → Gold (aggregated) layers
- **Delta Lake Integration**: ACID transactions and time travel capabilities
- **Real-time Analytics**: Business metrics including click events, success rates, and delivery percentages
- **Interactive Dashboard**: Streamlit-based visualization with auto-refresh

## 🛠️ Tech Stack

- **Data Generation**: Python, Faker, UUID
- **Message Broker**: Apache Kafka
- **Stream Processing**: Apache Spark (Structured Streaming)
- **Storage**: Delta Lake
- **Visualization**: Streamlit
- **Data Format**: JSON, Delta

## 📁 Project Structure

```
e_commerce_transaction_real_time_processing
├── airflow
│   └── dags
├── data
│   ├── bronze
│   │   ├── click_event
│   │   ├── payment_event
│   │   ├── purchase_event
│   │   └── shipment_event
│   ├── gold
│   │   ├── click_event
│   │   ├── payment_event
│   │   ├── purchase_event
│   │   └── shipment_event
│   └── silver
│       ├── click_event
│       ├── payment_event
│       ├── purchase_event
│       └── shipment_event
├── kafka_stream
│   ├── data_generator
│   └── producer
├── notebooks
├── scripts
├── README.md
└── requirements.txt

```

## 📦 Prerequisites

- Python 3.8+
- Apache Kafka
- Apache Spark 3.x
- Delta Lake
- Java 8 or 11

## 🚀 Installation

1. **Clone the repository**
```bash
git clone <repository-url>
cd <project-directory>
```

2. **Install Python dependencies**
```bash
pip install -r requirements.txt
```

3. **Start Kafka**
```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka Server
bin/kafka-server-start.sh config/server.properties
```

## 💻 Usage

**Important**: Start components in the following order:

1. **Start Kafka** (if not already running)
```bash
# Start Zookeeper and Kafka server as shown above
```

2. **Run Data Generator**
```bash
python3 -m kafka_stream.producer.run
```

3. **Start Bronze Layer**
```bash
python /home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/scripts/bronze.py
```

4. **Start Silver Layer**
```bash
python /home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/scripts/silver.py
```

5. **Start Gold Layer**
```bash
python3 /home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/scripts/gold.py
```

6. **Launch Streamlit Dashboard**
```bash
streamlit run streamlit_app.py
```

The dashboard will be available at `http://localhost:8501`

## 📊 Data Schema

### Click Events
```python
{
    "event_id": "uuid",
    "event_time": "ISO timestamp",
    "user_id": "string",
    "session_id": "string",
    "event_type": "product_view|add_to_cart|search",
    "product_id": "string",
    "category": "string",
    "page_url": "string",
    "referrer_page": "string",
    "device_type": "mobile|desktop|tablet",
    "ip_address": "IPv4",
    "user_agent": "string",
    "store_location": "string"
}
```

### Purchase Events
```python
{
    "transaction_id": "uuid",
    "event_time": "ISO timestamp",
    "user_id": "string",
    "session_id": "string",
    "product_id": "string",
    "category": "string",
    "quantity": "integer",
    "price": "float",
    "order_value": "float",
    "currency": "NPR",
    "billing_country": "Nepal",
    "shipping_country": "Nepal",
    "ip_address": "IPv4",
    "device_type": "string",
    "user_agent": "string",
    "store_location": "string",
    "fraud_label": "boolean"
}
```

### Payment Events
```python
{
    "payment_id": "uuid",
    "event_time": "ISO timestamp",
    "transaction_id": "uuid",
    "user_id": "string",
    "amount": "float",
    "currency": "NPR",
    "payment_method": "credit_card|khalti|esewa|wallet|IME Pay",
    "payment_status": "success|failed",
    "failure_reason": "string|null",
    "ip_address": "IPv4",
    "device_type": "string",
    "user_agent": "string",
    "billing_country": "Nepal",
    "store_location": "string"
}
```

### Shipment Events
```python
{
    "shipment_id": "uuid",
    "event_time": "ISO timestamp",
    "transaction_id": "uuid",
    "user_id": "string",
    "carrier": "Pathao|Daraz|Yango|Courier",
    "status": "shipped|in_transit|delivered",
    "estimated_delivery": "ISO timestamp",
    "actual_delivery": "null",
    "tracking_number": "uuid",
    "shipping_country": "Nepal",
    "billing_country": "Nepal",
    "store_location": "string"
}
```

## 🔄 Pipeline Layers

### Bronze Layer
- **Purpose**: Raw data ingestion
- **Process**: Reads from Kafka topics → Writes to Delta Lake with checkpointing
- **Output**: Raw JSON data stored in Delta format

### Silver Layer
- **Purpose**: Data transformation
- **Process**: Reads from Bronze Delta tables → Minimal transformations → Writes to Delta Lake
- **Output**: Structured data ready for analytics
- **Note**: Currently passes data through without extensive cleaning

### Gold Layer
- **Purpose**: Business analytics and aggregations
- **Process**: Reads from Silver tables → Applies business logic → Writes aggregated metrics
- **Metrics**:
  - Click event counts
  - Payment success rates
  - Delivery percentages
- **Output Mode**: Complete (full refresh)
- **Output**: Business-ready analytics tables

### Streamlit Dashboard
- **Purpose**: Real-time visualization
- **Features**:
  - Auto-refreshing metrics
  - Interactive charts and graphs
  - Business KPI monitoring
- **Data Source**: Gold layer Delta tables

## 🚧 Future Enhancements

- [ ] **Airflow Integration**: Automate pipeline orchestration
- [ ] **Auto-start Scripts**: Single command to start all components
- [ ] **Data Quality Checks**: Implement validation in Silver layer
- [ ] **Advanced Analytics**: Add ML models for fraud detection and recommendations
- [ ] **Configurable Refresh Intervals**: Parameterize Streamlit refresh rates
- [ ] **Monitoring & Alerting**: Add pipeline health monitoring
- [ ] **Docker Containerization**: Package entire pipeline
- [ ] **CI/CD Pipeline**: Automated testing and deployment

---

**Note**: This project is currently in development. Manual startup of all components is required. Airflow automation is planned for future releases.