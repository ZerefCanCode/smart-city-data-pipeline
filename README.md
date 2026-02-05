### Real-Time Smart City Data Engineering Pipeline

### Project Overview
This project implements a comprehensive **end-to-end data engineering pipeline** for a Smart City. It simulates real-time IoT data streams from vehicles, GPS, traffic cameras, weather sensors, and emergency services. The data is ingested via **Apache Kafka**, processed in real-time using **Apache Spark Structured Streaming**, and persisted into an **AWS S3 Data Lake** in **Parquet** format for downstream analytics.


### Architecture
* **Data Generation:** Custom Python scripts simulating 5 distinct IoT data streams.
* **Message Broker:** **Apache Kafka** (Confluent) orchestrated in Docker.
* **Stream Processing:** **PySpark** Structured Streaming for real-time transformation and schema enforcement.
* **Storage (Data Lake):** **AWS S3** used as the primary sink for scalable, durable data storage.
* **Infrastructure:** Fully containerized environment using **Docker Compose**.

### Tech Stack
* **Language:** Python 3.9+
* **Streaming:** Apache Kafka, Spark Structured Streaming
* **Cloud:** AWS S3, IAM
* **Containerization:** Docker, Docker Compose
* **Data Format:** JSON (Input), Apache Parquet (Output)


### 🚦 Getting Started

#### 1. Prerequisites
* Docker & Docker Compose installed.
* AWS Account with an S3 Bucket.
* Python 3.x installed locally.

#### 2. Configuration
Clone the repository and set up your credentials:
```bash
# Rename the config template
cp jobs/config.sample.py jobs/config.py