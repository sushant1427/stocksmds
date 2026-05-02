# 📊 Real-Time Stock Market Data Pipeline

## 🚀 Overview
This project demonstrates a real-time stock market data pipeline that ingests, processes, and transforms streaming data using modern data engineering tools.

The pipeline simulates real-time stock data flow and processes it through multiple stages including streaming, storage, transformation, and analytics.

---

## 🏗️ Architecture

Producer → Kafka → Consumer → Object Storage (MinIO) → Snowflake → dbt → Analytics

---

## ⚙️ Tech Stack

- Python
- Apache Kafka
- Apache Airflow
- MinIO (Object Storage)
- Snowflake (Data Warehouse)
- dbt (Data Transformation)
- Docker

---

## 🔄 Workflow

1. **Producer**
   - Generates real-time stock data
   - Sends data to Kafka topic

2. **Kafka**
   - Acts as a message broker for streaming data

3. **Consumer**
   - Consumes data from Kafka
   - Stores raw data into MinIO

4. **Airflow DAG**
   - Moves data from MinIO to Snowflake

5. **Snowflake**
   - Stores structured data for analysis

6. **dbt**
   - Transforms raw data into analytics-ready models

---

## 📂 Project Structure
