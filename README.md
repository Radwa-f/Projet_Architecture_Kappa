# 🚀 Kappa Architecture for Real-Time News Classification

A complete real-time streaming pipeline for automatic news article classification using Apache Kafka, Apache NiFi, Spark ML, Elasticsearch, and Kibana.

![Architecture](https://github.com/user-attachments/assets/d4679c0e-f96c-44e2-8567-38c3c291dc10)

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Project Structure](#project-structure)
- [Installation](#installation)
  - [AWS Infrastructure](#aws-infrastructure)
  - [Apache Kafka](#apache-kafka)
  - [Apache NiFi](#apache-nifi)
  - [Azure Databricks](#azure-databricks)
  - [Elastic Cloud](#elastic-cloud)
- [ML Model](#ml-model)
- [Usage](#usage)
- [Results](#results)
- [Contributors](#contributors)
- [License](#license)

## 🎯 Overview

This project implements a **Kappa Architecture** for real-time analysis and classification of news articles. The system ingests streaming data from NewsAPI, processes it through a unified streaming pipeline, classifies articles into categories using a Naive Bayes model, and visualizes results in real-time dashboards.

### Key Features

- ✅ Real-time data ingestion from NewsAPI
- ✅ Data validation and cleaning with Apache NiFi
- ✅ Distributed message streaming with Apache Kafka
- ✅ Machine Learning classification with Spark ML
- ✅ Real-time visualization with Elasticsearch & Kibana
- ✅ ~89% classification accuracy

## 🏗️ Architecture

```
┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│   NewsAPI    │───▶│  Apache NiFi │───▶│ Apache Kafka │
│   (Source)   │    │  (AWS EC2)   │    │  (AWS EC2)   │
└──────────────┘    └──────────────┘    └──────────────┘
                                               │
                                               ▼
                    ┌──────────────┐    ┌──────────────┐
                    │    Kibana    │◀───│  Databricks  │
                    │(Elastic Cloud)│    │ Spark ML     │
                    └──────────────┘    │   (Azure)    │
                           ▲            └──────────────┘
                           │                   │
                    ┌──────────────┐           │
                    │Elasticsearch │◀──────────┘
                    │(Elastic Cloud)│
                    └──────────────┘
```

### Why Kappa Architecture?

Unlike Lambda Architecture which maintains separate batch and speed layers, Kappa Architecture uses a single streaming pipeline for all data processing. This provides:

- **Simplicity**: One codebase to maintain
- **Consistency**: No synchronization between layers
- **Reprocessing**: Replay from Kafka log when needed

## 🛠️ Technologies

| Component | Technology | Purpose | Hosting |
|-----------|------------|---------|---------|
| Data Source | NewsAPI | Real-time news articles | External API |
| Data Ingestion | Apache NiFi 1.28.0 | Validation & routing | AWS EC2 |
| Message Broker | Apache Kafka 3.7.0 (KRaft) | Stream distribution | AWS EC2 |
| Stream Processing | Spark Streaming | Real-time processing | Azure Databricks |
| ML Model | Spark ML (Naive Bayes) | Text classification | Azure Databricks |
| Storage | Elasticsearch 8.11 | Indexed storage | Elastic Cloud |
| Visualization | Kibana | Real-time dashboards | Elastic Cloud |

## 📁 Project Structure

```
kappa-news-classification/
├── README.md
├── references.md
├── databricks/
│   ├── 01_model_training.py      # Naive Bayes model training
│   └── 02_spark_streaming.py     # Kafka to Elasticsearch streaming
├── kafka/
│   ├── docker-compose.yml        # Kafka deployment config
│   └── kafka-consumer.py         # Test consumer script
├── nifi/
│   └── flow-template.xml         # NiFi pipeline template
├── elasticsearch/
│   └── index-mapping.json        # ES index configuration
└── assets/
    └── architecture.png          # Architecture diagram
```

## 🚀 Installation

### Prerequisites

- AWS Account (Free Tier)
- Azure Account (Student or Free Trial)
- Elastic Cloud Account (14-day trial)
- NewsAPI Key (free tier)
- Docker installed locally

### AWS Infrastructure

#### 1. Launch EC2 Instances

Launch two `t3.micro` instances with Ubuntu 22.04 LTS:
- Instance 1: NiFi (Security Group: ports 22, 8443)
- Instance 2: Kafka (Security Group: ports 22, 9092, 9093)

#### 2. Configure Swap Memory (Both Instances)

```bash
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

#### 3. Install Docker (Both Instances)

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg lsb-release
sudo mkdir -p /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io
sudo usermod -aG docker $USER
```

### Apache Kafka

Deploy Kafka in KRaft mode (no Zookeeper):

```bash
docker run -d \
  --name kafka \
  -p 9092:9092 \
  -p 9093:9093 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9094,EXTERNAL://0.0.0.0:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://<PRIVATE_IP>:9092,EXTERNAL://<PUBLIC_IP>:9093 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9094 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_LOG_DIRS=/tmp/kraft-combined-logs \
  apache/kafka:3.7.0
```

### Apache NiFi

```bash
docker run -d \
  --name nifi \
  -p 8443:8443 \
  -e SINGLE_USER_CREDENTIALS_USERNAME=admin \
  -e SINGLE_USER_CREDENTIALS_PASSWORD=YourSecurePassword123 \
  apache/nifi:1.28.0
```

Access NiFi at: `https://<NIFI_PUBLIC_IP>:8443/nifi`

### Azure Databricks

1. Create Azure Databricks workspace
2. Create ML cluster (Runtime: 15.4 LTS ML)
3. Upload notebooks from `databricks/` folder
4. Run training notebook first, then streaming notebook

### Elastic Cloud

1. Sign up at [cloud.elastic.co](https://cloud.elastic.co)
2. Create deployment (Azure, North Europe)
3. Note Elasticsearch endpoint and create API key
4. Access Kibana for visualizations

## 🤖 ML Model

### Dataset

- **Name**: AG News
- **Size**: 120,000 training articles, 7,600 test articles
- **Categories**: World, Sports, Business, Science/Tech

### Pipeline

```
Text → Tokenizer → StopWordsRemover → TF-IDF (20,000 features) → Naive Bayes
```

### Training Code

```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF, StringIndexer
from pyspark.ml.classification import NaiveBayes

pipeline = Pipeline(stages=[
    StringIndexer(inputCol="category", outputCol="label"),
    Tokenizer(inputCol="text", outputCol="words"),
    StopWordsRemover(inputCol="words", outputCol="filtered_words"),
    HashingTF(inputCol="filtered_words", outputCol="raw_features", numFeatures=20000),
    IDF(inputCol="raw_features", outputCol="features", minDocFreq=5),
    NaiveBayes(smoothing=3.5)
])

model = pipeline.fit(train_df)
model.save("/FileStore/models/news_classifier_final")
```

## 📊 Results

### Model Performance

| Metric | Value |
|--------|-------|
| Accuracy | 89.18% |
| Weighted Precision | 88.81% |
| Weighted Recall | 88.82% |
| F1-Score | 88.25% |

### Smoothing Optimization

| Smoothing | Accuracy |
|-----------|----------|
| 0.1 | 88.63% |
| 1.0 | 88.99% |
| 2.0 | 89.11% |
| **3.5** | **89.18%** |
| 5.0 | 89.18% |

### System Performance

| Metric | Value |
|--------|-------|
| End-to-End Latency | ~1 second |
| Throughput | 60-100 articles/min |
| Streaming Batch Interval | 10 seconds |

## 🖥️ Usage

### 1. Start Kafka Consumer (Test)

```python
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'news-stream',
    bootstrap_servers=['<KAFKA_IP>:9093'],
    auto_offset_reset='latest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for message in consumer:
    print(f"Title: {message.value.get('title')}")
```

### 2. Run Spark Streaming

Execute the streaming notebook in Databricks to start consuming from Kafka and sending predictions to Elasticsearch.

### 3. View Dashboards

Access Kibana dashboards to see real-time classification results.

## 👥 Contributors

- **[Your Name]** - Spark ML & Streaming, Elasticsearch, Kibana
- **[Teammate Name]** - AWS Infrastructure, NiFi, Kafka

## 📄 License

This project is part of the Big Data course at ENSA El Jadida, 2024-2025.

---

⭐ If you found this project helpful, please give it a star!
