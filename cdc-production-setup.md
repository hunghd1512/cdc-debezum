# CDC PostgreSQL Debezium Kafka — Hướng dẫn Setup Production

> **Phạm vi:** Triển khai hệ thống CDC Debezium trên môi trường Production.
> **Yêu cầu tiền đề:** Đọc [cdc-architecture-overview.md](./cdc-architecture-overview.md) trước để hiểu bản chất.

---

## Mục lục

1. [Kiểm tra trước khi bắt đầu](#1-kiểm-tra-trước-khi-bắt-đầu)
2. [Cấu hình PostgreSQL Source](#2-cấu-hình-postgresql-source)
3. [Kafka KRaft Cluster (không Zookeeper)](#3-kafka-kraft-cluster-không-zookeeper)
4. [Kafka Connect + Debezium](#4-kafka-connect--debezium)
5. [Source Connector — CDC PostgreSQL](#5-source-connector--cdc-postgresql)
6. [Sink Connector — JDBC Target](#6-sink-connector--jdbc-target)
7. [Security: SSL/TLS & Secrets](#7-security-ssltls--secrets)
8. [Monitoring & Alerting](#8-monitoring--alerting)
9. [Runbook vận hành hằng ngày](#9-runbook-vận-hành-hằng-ngày)
10. [Backup & Disaster Recovery](#10-backup--disaster-recovery)
11. [Troubleshooting thường gặp](#11-troubleshooting-thường-gặp)
12. [Checklist trước Go-Live](#12-checklist-trước-go-live)

---

## 1. Kiểm tra trước khi bắt đầu

### 1.1 Môi trường yêu cầu

| Thành phần | Phiên bản tối thiểu | Khuyến nghị |
|-----------|--------------------|-------------|
| PostgreSQL | 10+ | 15+ |
| Kafka | 3.3+ | 3.7+ (KRaft) |
| Debezium Connector | 2.4+ | 2.7+ |
| Java (Kafka Connect) | 17 | 21 LTS |
| Docker / Podman | 24+ | Latest |
| Kubernetes (nếu dùng K8s) | 1.28+ | 1.30+ |

### 1.2 Checklist hạ tầng

```bash
# 1. Kiểm tra kết nối từ Kafka Connect node đến PostgreSQL
nc -zv <PG_HOST> 5432

# 2. Kiểm tra network security group / firewall
# Mở port 5432 (PostgreSQL) từ Kafka Connect subnet

# 3. Kiểm tra CPU/RAM trên server
free -h && nproc

# 4. Kiểm tra disk I/O
df -h
# Kafka cần disk có throughput cao (SSD NVMe khuyến nghị)
# Ước tính: 1000 events/s × avg_event_size × retention_days × 2 (replication)

# 5. Kiểm tra PostgreSQL parameters
psql -h <PG_HOST> -U <ADMIN> -c "SHOW wal_level;"
psql -h <PG_HOST> -U <ADMIN> -c "SELECT * FROM pg_replication_slots;"
```

### 1.3 Capacity Planning

| Thông số | Ước tính |
|---------|----------|
| Số bảng CDC | N bảng |
| Events/giây (peak) | M (estimate từ logs/queries) |
| Avg message size | ~1-5 KB |
| Retention | 7 ngày (Kafka) |
| Replication factor | 3 |
| Disk cho Kafka (3 brokers) | `(M × 3KB × 86400 × 7) / 3 ≈ X GB` |
| RAM cho Kafka | 8 GB/node minimum |
| RAM cho Kafka Connect | 4 GB + 2 GB per connector |

---

## 2. Cấu hình PostgreSQL Source

### 2.1 Cấu hình `postgresql.conf`

```ini
# ── WAL Configuration ─────────────────────────────────────────
wal_level = logical                    # BẮT BUỘC: enable logical replication
max_wal_senders = 10                  # Số replication connections tối đa
max_replication_slots = 10            # Số slot tối đa (1 slot/connector + buffer)
max_wal_size = 1GB                    # WAL size trước khi checkpoint
min_wal_size = 80MB

# ── Connection Pool ──────────────────────────────────────────
max_connections = 200                  # Tăng nếu nhiều app cùng kết nối

# ── Logging ───────────────────────────────────────────────────
log_replication_commands = on          # Log lệnh replication (audit)

# ── Performance ─────────────────────────────────────────────
shared_buffers = 256MB                # Tùy RAM server (25% RAM)
effective_cache_size = 1GB             # Estimate cache available
work_mem = 64MB
maintenance_work_mem = 256MB

# ── SSL (BẮT BUỘC Production) ──────────────────────────────
ssl = on
ssl_ca_file = '/etc/ssl/certs/root-ca.crt'
ssl_cert_file = '/etc/ssl/server.crt'
ssl_key_file = '/etc/ssl/server.key'
ssl_prefer_server_ciphers = on

# ── Security ──────────────────────────────────────────────────
password_encryption = scram-sha-256    # Khuyến nghị: scram-sha-256 hoặc md5
```

**Áp dụng:**
```bash
# Restart PostgreSQL sau khi thay đổi postgresql.conf
sudo systemctl restart postgresql
```

### 2.2 Tạo User và Quyền cho CDC (Principle of Least Privilege)

```sql
-- ============================================================
-- Bước 1: Tạo user riêng cho CDC — KHÔNG dùng superuser
-- ============================================================
CREATE USER cdc_user WITH LOGIN
  PASSWORD 'PLACEHOLDER_REPLACE_WITH_VAULT';  -- Sẽ thay bằng secret

-- ============================================================
-- Bước 2: Cấp quyền tối thiểu
-- ============================================================
-- Quyền trên database
GRANT CONNECT ON DATABASE <SOURCE_DATABASE> TO cdc_user;

-- Quyền trên schema
GRANT USAGE ON SCHEMA public TO cdc_user;

-- Quyền SELECT trên các bảng cần CDC
GRANT SELECT ON TABLE public.NguoiDung TO cdc_user;
GRANT SELECT ON TABLE public.ChucVu TO cdc_user;
GRANT SELECT ON TABLE public.DonVi TO cdc_user;
-- Thêm bảng mới: GRANT SELECT ON TABLE public.<TABLE> TO cdc_user;

-- Quyền REPLICATION (BẮT BUỘC cho logical replication)
ALTER USER cdc_user WITH REPLICATION;

-- ============================================================
-- Bước 3: Tạo Publication cho các bảng CDC
-- ============================================================
CREATE PUBLICATION cdc_publication FOR TABLE
  public.NguoiDung,
  public.ChucVu,
  public.DonVi;

-- Hoặc publication cho toàn bộ schema (cẩn thận với bảng lớn)
-- CREATE PUBLICATION cdc_publication FOR ALL TABLES;

-- ============================================================
-- Bước 4: Xác nhận cấu hình
-- ============================================================
-- Kiểm tra user
SELECT usename, usesuper, userepl
FROM pg_catalog.pg_user
WHERE usename = 'cdc_user';

-- Kiểm tra publication
SELECT * FROM pg_publication;

-- Kiểm tra quyền
SELECT grantee, privilege_type, table_name
FROM information_schema.table_privileges
WHERE grantee = 'cdc_user';
```

### 2.3 Verify WAL và Replication Slot

```sql
-- Kiểm tra WAL level
SHOW wal_level;

-- Kiểm tra replication slots (trước khi tạo connector)
SELECT slot_name, plugin, slot_type, active, restart_lsn,
       confirmed_flush_lsn
FROM pg_replication_slots;

-- Nếu slot đang inactive lâu → có thể Debezium đã stop
-- restart_lsn + confirmed_flush_lsn cho biết vị trí lag
```

---

## 3. Kafka KRaft Cluster (không Zookeeper)

### 3.1 Docker Compose — Kafka KRaft (3 brokers)

**File:** `kafka-kraft/docker-compose.yml`

```yaml
version: "3.9"

# ================================================================
# Kafka KRaft Cluster — 3 Nodes, không Zookeeper
# ================================================================
services:
  # ── Kafka Broker 1 ──────────────────────────────────────────
  kafka-1:
    image: bitnami/kafka:3.7.0
    container_name: kafka-1
    hostname: kafka-1
    restart: unless-stopped
    ports:
      - "9092:9092"   # PLAINTEXT (internal)
      - "29092:29092" # PLAINTEXT_HOST (external, chỉ dev)
    environment:
      # KRaft mode — không có Zookeeper
      KAFKA_CFG_NODE_ID: 1
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,PLAINTEXT_HOST://:29092
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://kafka-1:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_CFG_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER

      # Security — Production: thay PLAINTEXT bằng SSL/SASL
      ALLOW_PLAINTEXT_LISTENER: "yes"  # ⚠️ Tạm thời — xem section Security

      # Auto create topic
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "false"  # ✅ Production: false

      # Partition & Replication
      KAFKA_CFG_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_CFG_NUM_PARTITIONS: 3
      KAFKA_CFG_MIN_INSYNC_REPLICAS: 2

      # Log retention
      KAFKA_CFG_LOG_RETENTION_HOURS: 168          # 7 ngày
      KAFKA_CFG_LOG_SEGMENT_BYTES: 1073741824     # 1GB per segment
      KAFKA_CFG_LOG_RETENTION_CHECK_INTERVAL_MS: 300000

      # Compression
      KAFKA_CFG_MESSAGE_FORMAT_VERSION: "3.7"
      KAFKA_CFG_COMPRESSION_TYPE: "lz4"

      # JMX (monitoring)
      KAFKA_JMX_OPTS: "-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.port=9991 -Dcom.sun.management.jmxremote.rmi.port=9991"
    volumes:
      - kafka1_data:/bitnami/kafka
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics.sh --bootstrap-server localhost:9092 --list"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s

  # ── Kafka Broker 2 ──────────────────────────────────────────
  kafka-2:
    image: bitnami/kafka:3.7.0
    container_name: kafka-2
    hostname: kafka-2
    restart: unless-stopped
    ports:
      - "9093:9092"
      - "29093:29092"
    environment:
      KAFKA_CFG_NODE_ID: 2
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,PLAINTEXT_HOST://:29092
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://kafka-2:9092,PLAINTEXT_HOST://localhost:29093
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_CFG_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      ALLOW_PLAINTEXT_LISTENER: "yes"
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "false"
      KAFKA_CFG_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_CFG_NUM_PARTITIONS: 3
      KAFKA_CFG_MIN_INSYNC_REPLICAS: 2
      KAFKA_CFG_LOG_RETENTION_HOURS: 168
      KAFKA_CFG_MESSAGE_FORMAT_VERSION: "3.7"
      KAFKA_JMX_OPTS: "-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.port=9992 -Dcom.sun.management.jmxremote.rmi.port=9992"
    volumes:
      - kafka2_data:/bitnami/kafka
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics.sh --bootstrap-server localhost:9092 --list"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s

  # ── Kafka Broker 3 ──────────────────────────────────────────
  kafka-3:
    image: bitnami/kafka:3.7.0
    container_name: kafka-3
    hostname: kafka-3
    restart: unless-stopped
    ports:
      - "9094:9092"
      - "29094:29092"
    environment:
      KAFKA_CFG_NODE_ID: 3
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,PLAINTEXT_HOST://:29092
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://kafka-3:9092,PLAINTEXT_HOST://localhost:29094
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_CFG_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      ALLOW_PLAINTEXT_LISTENER: "yes"
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "false"
      KAFKA_CFG_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_CFG_NUM_PARTITIONS: 3
      KAFKA_CFG_MIN_INSYNC_REPLICAS: 2
      KAFKA_CFG_LOG_RETENTION_HOURS: 168
      KAFKA_CFG_MESSAGE_FORMAT_VERSION: "3.7"
      KAFKA_JMX_OPTS: "-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.port=9993 -Dcom.sun.management.jmxremote.rmi.port=9993"
    volumes:
      - kafka3_data:/bitnami/kafka
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics.sh --bootstrap-server localhost:9092 --list"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s

  # ── Kafka Connect + Debezium ──────────────────────────────────
  kafka-connect:
    image: quay.io/debezium/connect:3.0.0
    container_name: kafka-connect
    hostname: kafka-connect
    restart: unless-stopped
    ports:
      - "8083:8083"   # Kafka Connect REST API
      - "8084:8084"   # Optional: metrics/health
    environment:
      # Kafka connection
      BOOTSTRAP_SERVERS: kafka-1:9092,kafka-2:9092,kafka-3:9092
      GROUP_ID: kafka-connect-cluster

      # KRaft: dùng Kafka để lưu offset/config/status
      CONFIG_STORAGE_TOPIC: _connect_configs
      OFFSET_STORAGE_TOPIC: _connectOffsets
      STATUS_STORAGE_TOPIC: _connectStatuses
      CONFIG_STORAGE_REPLICATION_FACTOR: 3
      OFFSET_STORAGE_REPLICATION_FACTOR: 3
      STATUS_STORAGE_REPLICATION_FACTOR: 3

      # Key/Value converter — JSON với schema
      CONNECT_KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"

      # Internal topic cleanup
      CONNECT_CONFIG_STORAGE_TOPIC_REPLICATION_FACTOR: "3"
      CONNECT_OFFSET_STORAGE_TOPIC_REPLICATION_FACTOR: "3"
      CONNECT_STATUS_STORAGE_TOPIC_REPLICATION_FACTOR: "3"

      # Heap
      KAFKA_HEAP_OPTS: -Xms2g -Xmx4g

      # Producer/Consumer settings
      CONNECT_PRODUCER_RETRIES: "2147483647"
      CONNECT_CONSUMER_RETRIES: "2147483647"

      # Offset commit
      CONNECT_OFFSET_COMMIT_INTERVAL_MS: "5000"
      CONNECT_OFFSET_COMMIT_THRESHOLD_MS: "5000"

    depends_on:
      kafka-1:
        condition: service_healthy
      kafka-2:
        condition: service_healthy
      kafka-3:
        condition: service_healthy
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:8083/ | grep -q . || exit 1"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 120s

  # ── Kafka UI (Monitoring) ────────────────────────────────────
  kafka-ui:
    image: docker.redpanda.com/redpandadata/console:2.9.0
    container_name: kafka-ui
    restart: unless-stopped
    ports:
      - "8080:8080"
    environment:
      CONFIG_FILEPATH: /config.yaml
      KAFKA_CLUSTERS_0_NAME: production
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka-1:9092,kafka-2:9092,kafka-3:9092
      KAFKA_CLUSTERS_0_KAFKACONNECTENABLED: "true"
      KAFKA_CLUSTERS_0_KAFKACONNECTURLS_0: http://kafka-connect:8083
    depends_on:
      kafka-connect:
        condition: service_healthy

volumes:
  kafka1_data:
  kafka2_data:
  kafka3_data:
```

**Lưu ý quan trọng:**
- File trên dùng `ALLOW_PLAINTEXT_LISTENER: yes` — **CHỈ dùng trong môi trường dev nội bộ**. Xem [Section 7](#7-security-ssltls--secrets) để bật SSL.
- Thay thế bằng Kubernetes manifests nếu chạy trên K8s.

### 3.2 Khởi tạo Kafka topics cho Connect internal

Sau khi Kafka đã healthy, chạy script tạo topics:

```bash
# Tạo topics cho Kafka Connect internal storage
for topic in _connectConfigs _connectOffsets _connectStatuses; do
  kafka-topics.sh --create \
    --bootstrap-server localhost:9092 \
    --topic "$topic" \
    --partitions 3 \
    --replication-factor 3 \
    --config retention.ms=-1
done

# Tạo topic cho Debezium (thay đổi tên theo connector)
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic debezium-userprofile.public.NguoiDung \
  --partitions 6 \
  --replication-factor 3 \
  --config retention.ms=604800000 \
  --config cleanup.policy=delete
```

### 3.3 Start cluster

```bash
docker compose -f kafka-kraft/docker-compose.yml up -d

# Verify all healthy
docker compose -f kafka-kraft/docker-compose.yml ps

# Verify Kafka broker list
kafka-metadata.sh --snapshot kafka-kraft/data/__cluster_metadata-0/00000000000000000000.log 2>/dev/null | grep kafka | head -10

# Test produce/consume
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test-topic
# (Ctrl+C để thoát producer, mở consumer khác terminal)
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --from-beginning
```

---

## 4. Kafka Connect + Debezium

### 4.1 Kiểm tra Kafka Connect REST API

```bash
# Health check
curl -s http://localhost:8083/ | jq

# List connectors
curl -s http://localhost:8083/connectors | jq

# Plugins available
curl -s http://localhost:8083/connector-plugins | jq '.[].class'
# Mong muốn thấy:
# io.debezium.connector.postgresql.PostgresConnector
# io.debezium.connector.jdbc.JdbcSinkConnector  (Debezium 2.x)
# io.confluent.connect.jdbc.JdbcSinkConnector   (Confluent)
```

### 4.2 Cài thêm JDBC Sink Connector (nếu dùng Confluent JDBC)

```bash
# Tải Confluent JDBC Connector
mkdir -p kafka-connect/jdbc
cd kafka-connect/jdbc
curl -sL https://d1i4a75mxvzomq.cloudfront.net/confluent-connect-jdbc/jdbc-10.7.4.zip -o jdbc.zip
unzip -q jdbc.zip -d jdbc && rm jdbc.zip

# Copy vào plugin path (nếu chạy standalone)
# Với Docker, mount vào volume trong docker-compose.yml
```

---

## 5. Source Connector — CDC PostgreSQL

### 5.1 Tạo Secrets

**Sử dụng file `.env` (KHÔNG commit vào git):**

```bash
# kafka-kraft/.env
CDC_PG_HOST=10.60.100.50          # IP/FQDN PostgreSQL production
CDC_PG_PORT=5432
CDC_PG_DATABASE=nds_production
CDC_PG_USER=cdc_user
CDC_PG_PASSWORD=<PLACEHOLDER>      # Giá trị thực từ Vault
CDC_PG_SSL_MODE=require           # require / verify-full / verify-ca
CDC_PG_SSL_CERT=/secrets/client.crt
CDC_PG_SSL_KEY=/secrets/client.key
CDC_PG_SSL_ROOT_CERT=/secrets/root.crt
```

**Sử dụng HashiCorp Vault (production khuyến nghị):**

```bash
# Tạo secret trong Vault
vault kv put secret/cdc/postgresql \
  host="10.60.100.50" \
  port="5432" \
  database="nds_production" \
  username="cdc_user" \
  password="<VAULT_VALUE>"

# Gắn policy: chỉ Kafka Connect service account được đọc secret này
```

### 5.2 Source Connector Config — Full Production

**File:** `connectors/debezium-source-connector.json`

```json
{
  "name": "debezium-source-postgres-nds-prod",

  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",

  "database.hostname": "${env:CDC_PG_HOST}",
  "database.port": "${env:CDC_PG_PORT}",
  "database.dbname": "${env:CDC_PG_DATABASE}",
  "database.user": "${env:CDC_PG_USER}",
  "database.password": "${env:CDC_PG_PASSWORD}",

  "database.sslmode": "${env:CDC_PG_SSL_MODE}",
  "database.sslcert": "${env:CDC_PG_SSL_CERT}",
  "database.sslkey": "${env:CDC_PG_SSL_KEY}",
  "database.sslrootcert": "${env:CDC_PG_SSL_ROOT_CERT}",

  "plugin.name": "pgoutput",

  "publication.name": "cdc_publication",
  "publication.autocreate.mode": "filtered",

  "slot.name": "debezium_nds_prod_001",

  "topic.prefix": "nds-prod",

  "schema.include.list": "public",
  "table.include.list": "public.NguoiDung,public.ChucVu,public.DonVi",

  "snapshot.mode": "initial",
  "snapshot.locking.mode": "none",
  "snapshot.fetch.size": 10000,
  "snapshot.max.threads": 2,

  "heartbeat.interval.ms": 10000,
  "heartbeat.action.query": "DELETE FROM heartbeat WHERE applied=true AND ts_ms < NOW() - INTERVAL '1 hour'",

  "max.batch.size": 2048,
  "max.queue.size.in.bytes": 10485760,

  "decimal.handling.mode": "double",
  "time.precision.mode": "adaptive",

  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",

  "topic.creation.enable": "true",
  "topic.creation.default.partitions": 6,
  "topic.creation.default.replication.factor": 3,
  "topic.creation.default.min.insync.replicas": 2,
  "topic.creation.default.cleanup.policy": "delete",
  "topic.creation.default.retention.ms": 604800000,

  "transforms": "unwrap,InsertSourceMetadata",
  "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
  "transforms.unwrap.drop.tombstones": "false",
  "transforms.InsertSourceMetadata.type": "org.apache.kafka.connect.transforms.InsertField$Value",
  "transforms.InsertSourceMetadata.static.field": "environment",
  "transforms.InsertSourceMetadata.static.value": "production",

  "tasks.max": "1",

  "sanitize.field.names": "true",
  "provide.transaction.metadata": "true"
}
```

### 5.3 Đăng ký Source Connector

```bash
# Đăng ký connector
curl -i -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connectors/debezium-source-connector.json

# Kiểm tra trạng thái
curl -s http://localhost:8083/connectors/debezium-source-postgres-nds-prod/status | jq

# Xem connector tasks
curl -s http://localhost:8083/connectors/debezium-source-postgres-nds-prod/tasks | jq

# Update connector config (nếu cần thêm bảng)
# 1. Pause connector trước
curl -i -X PUT http://localhost:8083/connectors/debezium-source-postgres-nds-prod/pause
# 2. Update config
curl -i -X PUT http://localhost:8083/connectors/debezium-source-postgres-nds-prod/config \
  -H "Content-Type: application/json" \
  -d @connectors/debezium-source-connector-v2.json
# 3. Resume
curl -i -X PUT http://localhost:8083/connectors/debezium-source-postgres-nds-prod/resume
```

### 5.4 Verify Source Connector

```bash
# Kiểm tra connector đang RUNNING
curl -s http://localhost:8083/connectors/debezium-source-postgres-nds-prod/status | \
  jq '{name, connector: .connector.state, tasks: [.tasks[] | {state, worker_id}]}'

# Kiểm tra Kafka topic được tạo
kafka-topics.sh --bootstrap-server localhost:9092 --list | grep nds-prod

# Xem message đầu tiên
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic nds-prod.public.NguoiDung \
  --from-beginning \
  --max-messages 1 | jq .
```

---

## 6. Sink Connector — JDBC Target

### 6.1 Tạo Target Database và User

```sql
-- ── Tạo database đích ────────────────────────────────────────
CREATE DATABASE nds_target_db;

-- ── Tạo user riêng cho sink ──────────────────────────────────
CREATE USER sink_user WITH LOGIN PASSWORD '<STRONG_PASSWORD>';
GRANT CONNECT ON DATABASE nds_target_db TO sink_user;
GRANT CREATE ON SCHEMA public TO sink_user;

-- ── Tạo bảng đích ────────────────────────────────────────────
-- JDBC Sink cần bảng đích tồn tại sẵn (không tự tạo bảng)
-- Tạo schema tương ứng với source:
CREATE SCHEMA IF NOT EXISTS userprofile;

CREATE TABLE userprofile.NguoiDung (
  Id UUID PRIMARY KEY,
  VaiTro TEXT,
  AnhDaiDien TEXT,
  DonViId UUID NOT NULL,
  ChucVuId UUID,
  HoVaTen VARCHAR(255) NOT NULL,
  NgaySinh TIMESTAMPTZ,
  TrangThai BOOLEAN NOT NULL DEFAULT true,
  Username VARCHAR(100) NOT NULL UNIQUE,
  IsDeleted BOOLEAN NOT NULL DEFAULT false,
  CreatedAt BIGINT NOT NULL,
  CreatedBy UUID,
  ModifiedAt BIGINT NOT NULL,
  ModifiedBy UUID,
  TenantId UUID,
  RowVersion INT DEFAULT 0,
  synced_at TIMESTAMPTZ DEFAULT NOW()
);

-- Index cho query phổ biến
CREATE INDEX idx_nguoidung_donvi ON userprofile.NguoiDung(DonViId);
CREATE INDEX idx_nguoidung_username ON userprofile.NguoiDung(Username);
CREATE INDEX idx_nguoidung_trangthai ON userprofile.NguoiDung(TrangThai);

-- Tương tự cho ChucVu, DonVi...

-- ── Grant quyền cho sink_user ────────────────────────────────
GRANT USAGE ON SCHEMA userprofile TO sink_user;
GRANT INSERT, UPDATE, DELETE, SELECT ON userprofile.NguoiDung TO sink_user;
-- Với upsert: cần UPDATE
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA userprofile TO sink_user;

-- ── Tạo bảng cho DEBEZIUM_HEARTBEAT (nếu dùng heartbeat) ─────
CREATE TABLE IF NOT EXISTS public.heartbeat (
  id BIGSERIAL PRIMARY KEY,
  applied BOOLEAN DEFAULT false,
  ts_ms BIGINT,
  ts TIMESTAMPTZ DEFAULT NOW()
);
GRANT INSERT, SELECT, DELETE ON public.heartbeat TO cdc_user;
```

### 6.2 JDBC Sink Connector Config

**File:** `connectors/jdbc-sink-connector.json`

```json
{
  "name": "jdbc-sink-postgres-nds-prod",

  "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",

  "connection.url": "jdbc:postgresql://<TARGET_DB_HOST>:5432/nds_target_db",
  "connection.user": "${env:SINK_DB_USER}",
  "connection.password": "${env:SINK_DB_PASSWORD}",
  "connection.attempts": "3",
  "connection.backoff.ms": "10000",

  "topics": "nds-prod.public.NguoiDung,nds-prod.public.ChucVu,nds-prod.public.DonVi",

  "insert.mode": "upsert",
  "pk.mode": "record_value",
  "pk.fields": "Id",

  "auto.create": "false",
  "auto.evolve": "false",

  "delete.enabled": "true",

  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",

  "fields.whitelist": "Id,VaiTro,AnhDaiDien,DonViId,ChucVuId,HoVaTen,NgaySinh,TrangThai,Username,IsDeleted,CreatedAt,CreatedBy,ModifiedAt,ModifiedBy,TenantId,RowVersion",
  "fields.blacklist": "",

  "errors.tolerance": "none",
  "errors.log.enable": "true",
  "errors.log.include.messages": "true",
  "errors.deadletterqueue.topic.name": "dlq-jdbc-sink",
  "errors.deadletterqueue.context.headers.enable": "true",
  "errors.deadletterqueue.topic.replication.factor": "3",

  "batch.size": "2000",
  "batch.timeout.ms": "10000",

  "tasks.max": "2",

  "retry.backoff.ms": "3000",
  "retry.max.attempts": "10"
}
```

### 6.3 Đăng ký Sink Connector

```bash
# Đăng ký
curl -i -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connectors/jdbc-sink-connector.json

# Kiểm tra
curl -s http://localhost:8083/connectors/jdbc-sink-postgres-nds-prod/status | jq

# Verify data sync
psql -h <TARGET_DB_HOST> -U sink_user -d nds_target_db \
  -c "SELECT COUNT(*) FROM userprofile.NguoiDung;"

# Compare với source
psql -h <SOURCE_PG_HOST> -U cdc_user -d nds_production \
  -c "SELECT COUNT(*) FROM public.NguoiDung;"
```

---

## 7. Security: SSL/TLS & Secrets

### 7.1 PostgreSQL SSL

```bash
# Generate client certificate cho Kafka Connect → PostgreSQL
# Chạy trên PostgreSQL server hoặc CA server

# 1. Tạo CA
openssl genrsa -out ca-key.pem 4096
openssl req -x509 -new -nodes -key ca-key.pem -sha256 \
  -days 3650 -out ca-crt.pem \
  -subj "/CN=Internal-CA/O=Viettel"

# 2. Tạo client certificate cho Kafka Connect
openssl genrsa -out client-key.pem 4096
openssl req -new -key client-key.pem -out client.csr \
  -subj "/CN=kafka-connect/O=Viettel"

# 3. Sign bằng CA
openssl x509 -req -in client.csr -CA ca-crt.pem \
  -CAkey ca-key.pem -CAcreateserial \
  -out client-crt.pem -days 730 -sha256

# 4. Copy cert vào Kafka Connect container
# docker cp client-crt.pem kafka-connect:/secrets/client.crt
# docker cp client-key.pem kafka-connect:/secrets/client.key
# docker cp ca-crt.pem kafka-connect:/secrets/root.crt
```

### 7.2 Kafka SSL Listener (Production)

```yaml
# Bổ sung vào kafka broker environment trong docker-compose.yml

# SSL listener
KAFKA_CFG_LISTENERS: SSL://:9095,CONTROLLER://:9093,PLAINTEXT://:9092
KAFKA_CFG_ADVERTISED_LISTENERS: SSL://kafka-1:9095,PLAINTEXT://kafka-1:9092
KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,SSL:SSL,PLAINTEXT:PLAINTEXT

# SSL config
KAFKA_CFG_SSL_KEYSTORE_LOCATION: /bitnami/kafka/config/kafka.keystore.jks
KAFKA_CFG_SSL_KEYSTORE_PASSWORD: <KEYSTORE_PASSWORD>
KAFKA_CFG_SSL_KEY_PASSWORD: <KEY_PASSWORD>
KAFKA_CFG_SSL_TRUSTSTORE_LOCATION: /bitnami/kafka/config/kafka.truststore.jks
KAFKA_CFG_SSL_TRUSTSTORE_PASSWORD: <TRUSTSTORE_PASSWORD>
KAFKA_CFG_SSL_CLIENT_AUTH: "requested"  # requested / required

# ACL Authorization (Kafka RBAC)
KAFKA_CFG_AUTHORIZER_CLASS_NAME: org.apache.kafka.metadata.authorizer.StandardAuthorizer
KAFKA_CFG_ALLOW_EVERYONE_IF_NO_ACL_FOUND: "false"
KAFKA_CFG_SUPER_USERS: User:admin
```

### 7.3 Kafka Connect Secrets qua Kubernetes Secret (K8s)

```yaml
# kubernetes/cdc-secret.yaml
apiVersion: v1
kind: Secret
metadata:
  name: cdc-secrets
  namespace: cdc
type: Opaque
stringData:
  CDC_PG_PASSWORD: "<VAULT_VALUE>"
  SINK_DB_PASSWORD: "<VAULT_VALUE>"
---
apiVersion: v1
kind: Secret
metadata:
  name: cdc-ssl-certs
  namespace: cdc
type: tls
data:
  # base64 encoded: cat client.crt | base64
  tls.crt: <BASE64_CLIENT_CRT>
  tls.key: <BASE64_CLIENT_KEY>
  ca.crt: <BASE64_CA_CRT>
```

---

## 8. Monitoring & Alerting

### 8.1 Prometheus + Grafana Dashboard

```yaml
# docker-compose.monitoring.yml (thêm vào cluster)
  prometheus:
    image: prom/prometheus:v2.52.0
    container_name: prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml
      - ./prometheus/rules/cdc-alerts.yml:/etc/prometheus/cdc-alerts.yml
      - prometheus_data:/prometheus
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.retention.time=15d'
      - '--web.enable-lifecycle'

  grafana:
    image: grafana/grafana:11.2.0
    container_name: grafana
    ports:
      - "3000:3000"
    volumes:
      - grafana_data:/var/lib/grafana
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: "${GRAFANA_PASSWORD}"

  alertmanager:
    image: prom/alertmanager:v0.27.0
    ports:
      - "9093:9093"
    volumes:
      - ./alertmanager/alertmanager.yml:/etc/alertmanager/alertmanager.yml
```

### 8.2 Prometheus Rules — CDC Alerts

**File:** `prometheus/rules/cdc-alerts.yml`

```yaml
groups:
  - name: cdc_debezium
    rules:
      # ── Connector Down ─────────────────────────────────────
      - alert: CDCConnectorDown
        expr: kafka_connect_connector_state{state="FAILED"} == 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "CDC Connector {{ $labels.connector }} FAILED"
          description: "Connector {{ $labels.connector }} đang ở trạng thái FAILED. Kiểm tra ngay!"

      # ── Connector Paused ──────────────────────────────────
      - alert: CDCConnectorPaused
        expr: kafka_connect_connector_state{state="PAUSED"} == 1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "CDC Connector {{ $labels.connector }} PAUSED"
          description: "Connector đang paused. Resume nếu không có kế hoạch."

      # ── Consumer Lag cao ──────────────────────────────────
      - alert: CDCConsumerLagHigh
        expr: kafka_consumer_lag_sum > 100000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Consumer lag cao: {{ $value }} events"
          description: "Lag > 100K. Kiểm tra sink connector hoặc target DB performance."

      - alert: CDCConsumerLagCritical
        expr: kafka_consumer_lag_sum > 1000000
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Consumer lag NGHIÊM TRỌNG: {{ $value }} events"
          description: "Lag > 1M. Nguy cơ mất dữ liệu nếu retention hết!"

      # ── Task FAILED ──────────────────────────────────────
      - alert: CDCConnectorTaskFailed
        expr: kafka_connect_connector_task_state{state="FAILED"} == 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Connector Task {{ $labels.task_id }} FAILED"
          description: "Task của connector đã fail. Restart connector ngay."

      # ── Dead Letter Queue có message ──────────────────────
      - alert: CDCDLQHasMessages
        expr: kafka_topic_messages_in_total{topic=~"dlq-.*"} > 0
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Dead Letter Queue có message"
          description: "Có message trong DLQ topic. Xử lý ngay!"

      # ── Kafka Broker Down ─────────────────────────────────
      - alert: KafkaBrokerDown
        expr: up{job="kafka"} == 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Kafka Broker {{ $labels.instance }} DOWN"
          description: "Broker không phản hồi."

      # ── Disk Usage cao ────────────────────────────────────
      - alert: KafkaDiskUsageHigh
        expr: kafka_server_brokerquota_diskusage_percent > 80
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Kafka disk usage: {{ $value }}%"
          description: "Disk sắp đầy. Backup và scale thêm broker."

      # ── Sink Insert Error Rate ────────────────────────────
      - alert: CDCSinkErrorRate
        expr: rate(kafka_connect_sink_task_put_record_errors_total[5m]) > 0
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Sink connector có lỗi insert"
          description: "Có record ghi thất bại. Kiểm tra DLQ và target DB."

  - name: postgresql_replication
    rules:
      # ── Replication Slot Lag ───────────────────────────────
      - alert: PGReplicationSlotLagHigh
        expr: pg_replication_slot_lag_bytes > 1073741824  # > 1GB
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "PostgreSQL replication slot lag: {{ $value | humanize1024 }}"
          description: "Slot {{ $labels.slot_name }} có lag > 1GB. WAL có thể tích tụ."

      - alert: PGReplicationSlotLagCritical
        expr: pg_replication_slot_lag_bytes > 5368709120  # > 5GB
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "PostgreSQL replication slot lag NGHIÊM TRỌNG"
          description: "Slot lag > 5GB. WAL sẽ chiếm disk. Restart consumer ngay!"

      # ── WAL Files tăng nhanh ─────────────────────────────
      - alert: PGWALFilesGrowing
        expr: rate(pg_stat_bgwriter_buffers_alloc[5m]) > 1000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "WAL files tăng nhanh"
          description: " WAL allocation tăng nhanh. Kiểm tra replication slot."
```

### 8.3 Prometheus Scrape Config

**File:** `prometheus/prometheus.yml`

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

alerting:
  alertmanagers:
    - static_configs:
        - targets:
            - alertmanager:9093

rule_files:
  - "rules/cdc-alerts.yml"

scrape_configs:
  # Kafka Connect metrics
  - job_name: "kafka-connect"
    static_configs:
      - targets: ["kafka-connect:8083"]
    metrics_path: /

  # Kafka JMX (cần JMX Exporter sidecar)
  - job_name: "kafka-jmx"
    static_configs:
      - targets: ["kafka-1:9991", "kafka-2:9992", "kafka-3:9993"]

  # PostgreSQL (cần postgres_exporter)
  - job_name: "postgresql"
    static_configs:
      - targets: ["postgres-exporter:9187"]
```

---

## 9. Runbook vận hành hằng ngày

### 9.1 Healthcheck hằng ngày

```bash
#!/bin/bash
# scripts/cdc-daily-healthcheck.sh

CONNECTOR_NAME="debezium-source-postgres-nds-prod"
SINK_CONNECTOR="jdbc-sink-postgres-nds-prod"

echo "=== CDC Healthcheck $(date) ==="

# 1. Kiểm tra Kafka brokers
echo "[1/7] Kafka Brokers..."
for broker in 1 2 3; do
  result=$(kafka-topics.sh --bootstrap-server localhost:9092 \
    --describe --topic __consumer_offsets 2>/dev/null | grep "Leader: $broker")
  if [ -n "$result" ]; then
    echo "  Broker $broker: OK"
  else
    echo "  Broker $broker: ISSUE"
  fi
done

# 2. Kiểm tra connectors
echo "[2/7] Connectors..."
for conn in $CONNECTOR_NAME $SINK_CONNECTOR; do
  state=$(curl -s "http://localhost:8083/connectors/$conn/status" | \
    jq -r '.connector.state')
  echo "  $conn: $state"
done

# 3. Kiểm tra consumer lag
echo "[3/7] Consumer Lag..."
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --list 2>/dev/null | while read group; do
  lag=$(kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --group "$group" --describe 2>/dev/null | awk '{sum+=$5} END {print sum}')
  echo "  Group $group total lag: $lag"
done

# 4. Kiểm tra topics
echo "[4/7] Topics..."
kafka-topics.sh --bootstrap-server localhost:9092 --list | \
  grep -E "nds-prod|dlq" | while read topic; do
  msgs=$(kafka-run-class.sh kafka.tools.GetOffsetShell \
    --bootstrap-server localhost:9092 --topic "$topic" \
    --time -2 2>/dev/null | awk -F: '{sum+=$3} END {print sum}')
  echo "  $topic: $msgs messages"
done

# 5. Kiểm tra PG replication slot
echo "[5/7] PostgreSQL Replication Slot..."
psql -h $CDC_PG_HOST -U postgres -d $CDC_PG_DATABASE -c \
  "SELECT slot_name, active, restart_lsn, confirmed_flush_lsn,
   pg_size_pretty(pg_wal_lsn_diff(confirmed_flush_lsn, restart_lsn)) as lag
   FROM pg_replication_slots WHERE slot_type='logical';" 2>/dev/null

# 6. Kiểm tra target DB sync
echo "[6/7] Target DB Row Count..."
psql -h $SINK_DB_HOST -U sink_user -d nds_target_db -c \
  "SELECT 'NguoiDung' as tbl, COUNT(*) FROM userprofile.NguoiDung
   UNION ALL
   SELECT 'ChucVu', COUNT(*) FROM userprofile.ChucVu
   UNION ALL
   SELECT 'DonVi', COUNT(*) FROM userprofile.DonVi;" 2>/dev/null

# 7. Kiểm tra errors
echo "[7/7] Recent Errors..."
curl -s "http://localhost:8083/connectors/$CONNECTOR_NAME/status" | \
  jq '[.tasks[] | select(.state == "FAILED") | {task_id: .task_id, error: .trace}]'

echo "=== Done ==="
```

### 9.2 Thêm bảng mới vào CDC

```bash
# 1. Pause source connector
curl -X PUT http://localhost:8083/connectors/debezium-source-postgres-nds-prod/pause

# 2. Tạo bảng target (nếu chưa có)
psql -h <TARGET> -U sink_user -d nds_target_db << 'EOF'
CREATE TABLE userprofile.BangMoi (
  Id UUID PRIMARY KEY,
  TenBang VARCHAR(255),
  CreatedAt BIGINT NOT NULL,
  ModifiedAt BIGINT NOT NULL
);
EOF

# 3. Update connector config — thêm bảng vào table.include.list
# Sửa file connector config, thêm bảng mới:
# "table.include.list": "public.NguoiDung,public.ChucVu,public.DonVi,public.BangMoi"

# 4. Update connector
curl -X PUT http://localhost:8083/connectors/debezium-source-postgres-nds-prod/config \
  -H "Content-Type: application/json" \
  -d @connectors/debezium-source-connector-v2.json

# 5. Resume
curl -X PUT http://localhost:8083/connectors/debezium-source-postgres-nds-prod/resume

# 6. Verify
sleep 10
curl -s http://localhost:8083/connectors/debezium-source-postgres-nds-prod/status | jq '.connector.state'
kafka-topics.sh --list --bootstrap-server localhost:9092 | grep BangMoi
```

### 9.3 Restart connector (không mất offset)

```bash
# 1. Kiểm tra slot vẫn active trên PostgreSQL
psql -h <PG_HOST> -U postgres -d <DB> -c \
  "SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots;"

# 2. Restart connector — offset được giữ trong Kafka Offset topic
curl -X POST http://localhost:8083/connectors/debezium-source-postgres-nds-prod/restart

# 3. Hoặc restart task cụ thể
curl -X POST http://localhost:8083/connectors/debezium-source-postgres-nds-prod/tasks/0/restart

# 4. Verify offset không reset
curl -s "http://localhost:8083/connectors/debezium-source-postgres-nds-prod/tasks/0/status" | \
  jq '{state, offset: .state}'
```

---

## 10. Backup & Disaster Recovery

### 10.1 Kafka Topic Backup (Snapshot)

```bash
#!/bin/bash
# scripts/kafka-backup.sh

BACKUP_DIR="/backup/kafka/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$BACKUP_DIR"

TOPICS=(
  "nds-prod.public.NguoiDung"
  "nds-prod.public.ChucVu"
  "nds-prod.public.DonVi"
)

for topic in "${TOPICS[@]}"; do
  echo "Backing up $topic..."
  kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --reset-offsets --to-latest \
    --all-topics --execute \
    --topic "$topic" 2>/dev/null

  # Mirror topic sang backup cluster (nếu có DR cluster)
  kafka-mirror-maker-2-daemon.sh \
    --consumer.config etc/kafka/consumer.properties \
    --producer.config etc/kafka/producer.properties \
    --whitelist "$topic" &
done

echo "Backup completed: $BACKUP_DIR"
```

### 10.2 PostgreSQL Point-in-Time Recovery

```sql
-- Trên PostgreSQL primary (đã enable WAL archiving)
-- 1. Tạo base backup
SELECT pg_start_backup('base-backup');

-- 2. Copy data files ra backup location
-- 3. Stop backup
SELECT pg_stop_backup();

-- 3. Cấu hình recovery.conf / postgresql.conf cho PITR
-- recovery_target_time: '2026-01-01 00:00:00 UTC'
-- recovery_target_action: 'promote'
```

### 10.3 DR Scenario

| Sự cố | Ảnh hưởng | Hành động | SLA |
|--------|-----------|----------|-----|
| 1 Kafka broker down | Hệ thống vẫn chạy (RF=3) | Monitor, replace broker | 4h |
| 2 Kafka broker down | System degraded, có risk | **CRITICAL** — Fix ngay | 1h |
| PostgreSQL down | CDC dừng, slot lag tăng | Switch sang standby, promote | 30 phút |
| Connector FAILED | CDC dừng | Restart connector, verify offset | 15 phút |
| Target DB down | Sink fail, lag tăng | Target DB restore | 2h |
| Disk full (Kafka) | Producer blocked | Xóa old segments, scale disk | 1h |

---

## 11. Troubleshooting thường gặp

### 11.1 Debezium slot không đọc được

```sql
-- Kiểm tra slot
SELECT * FROM pg_replication_slots WHERE slot_name = 'debezium_nds_prod_001';

-- Nếu active = false → Debezium đã ngắt kết nối
-- Nếu lag lớn → Kiểm tra network, WAL disk

-- Nếu cần drop và tạo lại slot (CẨN THẬN: MẤT DATA):
-- CHỈ làm khi slot bị corrupted hoặc không thể recover
SELECT pg_drop_replication_slot('debezium_nds_prod_001');
```

### 11.2 Message không xuống sink

```bash
# 1. Kiểm tra topic có message không
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic nds-prod.public.NguoiDung --from-beginning --max-messages 1 | jq .

# 2. Kiểm tra sink connector group lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group connect-jdbc-sink --describe

# 3. Kiểm tra sink task errors
curl -s http://localhost:8083/connectors/jdbc-sink-postgres-nds-prod/tasks/0/status | \
  jq '.last_error'

# 4. Kiểm tra DLQ
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic dlq-jdbc-sink --from-beginning | jq .
```

### 11.3 PostgreSQL "too many replication slots"

```sql
-- Xem tất cả slot
SELECT slot_name, active, plugin, restart_lsn
FROM pg_replication_slots
WHERE slot_type = 'logical';

-- Drop slot không dùng
SELECT pg_drop_replication_slot('unused_slot_name');
```

### 11.4 WAL disk full

```
# Nguyên nhân: Slot không được consume → WAL tích lũy
# Giải pháp:
# 1. Resume Debezium connector
# 2. Tăng max_wal_size tạm thời
# 3. Hoặc: DROP slot (MẤT DATA CCDC — chỉ làm khi được approve)
```

---

## 12. Checklist trước Go-Live

### ✅ Cấu hình

- [ ] PostgreSQL `wal_level=logical`, `max_replication_slots >= N+2`
- [ ] User CDC với quyền REPLICATION, SELECT tối thiểu
- [ ] Publication tạo cho đúng các bảng
- [ ] Slot name duy nhất, chưa tồn tại trên PG
- [ ] `snapshot.mode = initial` (không phải `always`)
- [ ] `heartbeat.interval.ms` đã set
- [ ] `tasks.max = 1` cho PostgreSQL source
- [ ] Kafka KRaft 3-node, `replication.factor = 3`
- [ ] Topic đã tạo với partition/replication factor đúng

### ✅ Security

- [ ] PostgreSQL SSL bật (`sslmode=require` trở lên)
- [ ] Client certificate được mount vào Kafka Connect
- [ ] Password lấy từ Vault/Secret, không có trong code
- [ ] Firewall whitelist đúng IP
- [ ] Kafka ACL đã enable

### ✅ Monitoring

- [ ] Prometheus scrape targets đúng
- [ ] Grafana dashboard import thành công
- [ ] Alert rules đã kiểm tra (test alert)
- [ ] Channel thông báo (Slack/Email/PagerDuty) đã test
- [ ] DLQ topic đã tạo

### ✅ Vận hành

- [ ] Runbook healthcheck đã chạy thử
- [ ] Test restart connector (không mất offset)
- [ ] Test failover broker (kill 1 broker, system recover)
- [ ] Test thêm bảng mới vào CDC
- [ ] Data comparison: source row count = target row count
- [ ] Latency test: event timestamp → sink write timestamp < 5s

### ✅ Documentation

- [ ] DR Plan đã review
- [ ] On-call contact list đã phổ biến
- [ ] Architecture diagram đã vẽ và lưu
- [ ] Ticket handover đã tạo
