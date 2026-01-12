# 🚀 Real-time Data Synchronization Pipeline with CDC

## 📋 Tổng quan dự án

Dự án cá nhân xây dựng một data pipeline đồng bộ dữ liệu thời gian thực giữa **MySQL** và **MongoDB** sử dụng kiến trúc **Change Data Capture (CDC)** với Apache Kafka làm message broker trung gian.

Pipeline này được thiết kế theo hướng **event-driven architecture** nhằm đảm bảo tính nhất quán dữ liệu (data consistency) giữa hai hệ thống lưu trữ khác nhau trong thời gian gần thực (near real-time).

## 🛠️ Công nghệ sử dụng

| Công nghệ | Vai trò | Phiên bản |
|-----------|---------|-----------|
| **Apache Spark (PySpark)** | Data processing & transformation engine | 3.x |
| **Apache Kafka** | Distributed streaming platform | 2.x+ |
| **Debezium** | CDC connector cho MySQL | Latest |
| **MySQL** | Relational database (Source) | 8.0+ |
| **MongoDB** | NoSQL database (Target) | 4.x+ |
| **Python** | Programming language | 3.9+ |

## 🏗️ Kiến trúc hệ thống

```
┌─────────────────────────────────────────────────────────────────┐
│                     REAL-TIME CDC PIPELINE                       │
└─────────────────────────────────────────────────────────────────┘

┌──────────────┐                                    ┌──────────────┐
│              │   1. Initial Bulk Load             │              │
│    MySQL     │ ──────────────────────────────────▶│   MongoDB    │
│  (Source DB) │        (PySpark Batch)             │  (Target DB) │
│              │                                     │              │
└──────┬───────┘                                    └──────▲───────┘
       │                                                    │
       │ 2. CDC Events                                     │
       │ (INSERT/UPDATE/DELETE)                            │
       │                                                    │
       ▼                                                    │
┌──────────────┐         ┌──────────────┐          ┌──────┴───────┐
│              │         │              │          │              │
│  Debezium    │────────▶│    Kafka     │─────────▶│    Spark     │
│  Connector   │  MySQL  │   Topics     │   CDC    │  Structured  │
│              │  Binlog │              │  Stream  │  Streaming   │
└──────────────┘         └──────────────┘          └──────────────┘
```

### Luồng dữ liệu:

1. **Initial Bulk Ingestion**: Sử dụng PySpark để đọc toàn bộ dữ liệu từ MySQL và ghi vào MongoDB (one-time process)
2. **CDC Streaming**: Debezium Connector theo dõi MySQL binlog và stream các sự kiện thay đổi lên Kafka
3. **Real-time Sync**: Spark Structured Streaming consume messages từ Kafka, transform và đồng bộ vào MongoDB

## ✨ Tính năng chính

### 🔄 Change Data Capture (CDC)
- Theo dõi tất cả thay đổi dữ liệu trong MySQL (INSERT, UPDATE, DELETE) thông qua Debezium
- Capture các sự kiện ở mức row-level từ MySQL binlog
- Đảm bảo không bỏ sót bất kỳ thay đổi nào

### ⚡ Real-time Data Synchronization
- Đồng bộ dữ liệu với độ trễ thấp (near real-time latency)
- Xử lý streaming data với Spark Structured Streaming
- Hỗ trợ exactly-once semantics để tránh duplicate

### 🎯 Event-Driven Architecture
- Kiến trúc phi tập trung, loosely coupled
- Khả năng mở rộng cao (scalable)
- Fault-tolerant với Kafka message persistence

### 📊 Data Transformation
- Transform schema từ relational (MySQL) sang document-based (MongoDB)
- Denormalization và embedding documents cho MongoDB
- Xử lý các kiểu dữ liệu khác nhau giữa hai hệ thống

## 📂 Cấu trúc dự án

```
DE-DataPipeline/
├── config/                      # Configuration modules
│   ├── __init__.py
│   ├── database_config.py       # MySQL & MongoDB configs
│   └── spark_config.py          # Spark session configuration
│
├── databases/                   # Database connections & schemas
│   ├── __init__.py
│   ├── mongodb_connect.py       # MongoDB connection handler
│   ├── msql_connect.py          # MySQL connection handler
│   └── schema_manager.py        # Database schema creation
│
├── src/
│   ├── main.py                  # Main entry point
│   ├── kafka/                   # Kafka consumers/producers
│   │   └── __init__.py
│   │
│   ├── spark/                   # Spark processing modules
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── spark_transformation.py    # Data transformation logic
│   │   ├── spark_write_mongo.py       # MongoDB writer
│   │   └── spark_write_mysql.py       # MySQL writer
│   │
│   └── sql/
│       └── schema_mysql.sql     # MySQL schema definition
│
├── data/                        # Sample data
│   └── 2015-03-01-17.json
│
├── requirement.txt              # Python dependencies
└── README.md
```

## 🚀 Hướng dẫn cài đặt

### Yêu cầu hệ thống
- Python 3.9+
- Java 8 hoặc 11 (cho Apache Spark)
- Docker & Docker Compose (khuyến nghị)

### 1. Clone repository
```bash
git clone <repository-url>
cd DE-DataPipeline
```

### 2. Cài đặt Python dependencies
```bash
pip install -r requirement.txt
```

### 3. Cài đặt Apache Spark
```bash
# Download Spark từ https://spark.apache.org/downloads.html
# Hoặc sử dụng package manager
pip install pyspark
```

### 4. Setup MySQL
```bash
# Khởi động MySQL với binlog enabled
docker run -d \
  --name mysql-source \
  -p 3306:3306 \
  -e MYSQL_ROOT_PASSWORD=yourpassword \
  -e MYSQL_DATABASE=github_data \
  mysql:8.0 \
  --log-bin=mysql-bin \
  --binlog-format=ROW \
  --server-id=1
```

### 5. Setup MongoDB
```bash
docker run -d \
  --name mongodb-target \
  -p 27017:27017 \
  -e MONGO_INITDB_ROOT_USERNAME=admin \
  -e MONGO_INITDB_ROOT_PASSWORD=yourpassword \
  mongo:latest
```

### 6. Setup Kafka & Debezium
```bash
# Sử dụng Docker Compose để khởi động Kafka và Debezium
# Tạo docker-compose.yml với các services: Zookeeper, Kafka, Kafka Connect, Debezium
```

### 7. Cấu hình biến môi trường
Tạo file `.env` trong thư mục root:
```env
# MySQL Configuration
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_USER=root
MYSQL_PASSWORD=yourpassword
MYSQL_DATABASE=github_data

# MongoDB Configuration
MONGO_URI=mongodb://admin:yourpassword@localhost:27017/
MONGO_DATABASE=github_data
```

### 8. Khởi tạo Database Schema
```bash
python src/main.py
```

## 📖 Hướng dẫn sử dụng

### Bước 1: Initial Bulk Load
Nạp dữ liệu ban đầu từ MySQL vào MongoDB sử dụng PySpark:

```bash
python src/spark/spark_transformation.py
```

### Bước 2: Cấu hình Debezium Connector
Đăng ký MySQL connector với Debezium:

```bash
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d '{
  "name": "mysql-connector",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "database.hostname": "mysql-source",
    "database.port": "3306",
    "database.user": "root",
    "database.password": "yourpassword",
    "database.server.id": "1",
    "database.server.name": "mysql-server",
    "database.include.list": "github_data",
    "table.include.list": "github_data.USERS,github_data.REPOS,github_data.EVENTS,github_data.ORGS",
    "database.history.kafka.bootstrap.servers": "kafka:9092",
    "database.history.kafka.topic": "schema-changes.github_data"
  }
}'
```

### Bước 3: Chạy Spark Streaming Job
Khởi động Spark Structured Streaming để consume CDC events:

```bash
# Chạy streaming job để đồng bộ real-time
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.x.x,org.mongodb.spark:mongo-spark-connector_2.12:10.5.0 \
  src/spark/streaming_job.py
```

## 📊 Database Schema

### MySQL Schema (Relational)
- **USERS**: Thông tin người dùng GitHub
- **REPOS**: Thông tin repositories
- **ORGS**: Thông tin organizations
- **EVENTS**: Các sự kiện (ForkEvent, PushEvent, etc.)
- **REPO_OWNERSHIP**: Quan hệ sở hữu repo

### MongoDB Schema (Document-based)
- **users**: User documents với indexes
- **repos**: Repository documents (embedded owner info)
- **events**: Event documents (embedded actor, repo info)
- **orgs**: Organization documents

## 🔍 Monitoring & Troubleshooting

### Kiểm tra Kafka Topics
```bash
# List topics
kafka-topics.sh --list --bootstrap-server localhost:9092

# Monitor CDC events
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic mysql-server.github_data.USERS --from-beginning
```

### Kiểm tra Debezium Connector
```bash
# Check connector status
curl http://localhost:8083/connectors/mysql-connector/status
```

### Spark Streaming Metrics
- Truy cập Spark UI: http://localhost:4040
- Monitor batch processing time, input rate, và processing rate

## 🎯 Use Cases

1. **Data Warehouse Synchronization**: Đồng bộ OLTP database (MySQL) với analytical database (MongoDB)
2. **Microservices Data Sharing**: Chia sẻ dữ liệu giữa các services với event-driven pattern
3. **Data Migration**: Di chuyển dữ liệu từ relational sang NoSQL với zero downtime
4. **Real-time Analytics**: Cung cấp dữ liệu real-time cho dashboard và reporting

## 📝 Lessons Learned

- **CDC Best Practices**: Quan trọng phải enable MySQL binlog với format ROW
- **Schema Evolution**: Cần thiết kế schema transformation logic linh hoạt
- **Exactly-Once Semantics**: Sử dụng Kafka offset management và idempotent writes
- **Error Handling**: Implement retry logic và dead letter queue cho failed messages

## 🔮 Future Improvements

- [ ] Implement schema evolution handling
- [ ] Add data quality validation
- [ ] Implement metrics và monitoring với Prometheus/Grafana
- [ ] Add unit tests và integration tests
- [ ] Implement CI/CD pipeline
- [ ] Support multi-table joins trong transformation
- [ ] Add data lineage tracking

## 👨‍💻 Tác giả

**Dự án cá nhân** - Data Engineering Portfolio

## 📄 License

This project is open source and available under the MIT License.

## 🙏 Acknowledgments

- Apache Spark Community
- Debezium Project
- Confluent Kafka Documentation
- MongoDB Documentation
