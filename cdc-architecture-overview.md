# CDC PostgreSQL with Debezium & Kafka — Tổng quan kiến trúc

> **Mục tiêu:** Giải thích bản chất, luồng dữ liệu và các thành phần trong hệ thống CDC để đội phát triển hiểu rõ "chuyện gì đang xảy ra" trước khi nhảy vào config.

---

## 1. CDC là gì? Tại sao cần CDC?

### 1.1 Vấn đề cần giải quyết

Trong kiến trúc microservices hoặc hệ thống phân tán, dữ liệu thường nằm ở nhiều database khác nhau. Nhu cầu thực tế:

- **Nguồn dữ liệu (Source):** PostgreSQL — chứa dữ liệu nghiệp vụ chính
- **Hệ thống phân tích (Data Warehouse / Lake):** Cần đồng bộ dữ liệu
- **Các service khác:** Cần tiêu thụ thay đổi để xử lý nghiệp vụ riêng

**Cách cổ điển:**
- Poll liên tục: `SELECT * FROM table WHERE updated_at > last_check` → phí tài nguyên, lag, có thể miss data
- Trigger + queue: Thêm trigger vào mỗi bảng → ảnh hưởng performance DB chính

**Cách CDC:**
- Database tự log thay đổi (WAL — Write-Ahead Log)
- Một agent đọc log đó và publish ra message queue
- Không chạm vào application logic, không ảnh hưởng DB chính

### 1.2 Debezium là gì?

Debezium là một **distributed platform** chuyên đọc change events từ các database và publish chúng lên Kafka (hoặc broker khác).

**Bản chất hoạt động — 3 bước cốt lõi:**

```
┌─────────────────────────────────────────────────────────────┐
│                    PostgreSQL Database                        │
│                                                              │
│  Application                                                 │
│    │ INSERT/UPDATE/DELETE                                    │
│    ▼                                                          │
│  WAL (Write-Ahead Log)  ←── Replication Slot đăng ký         │
│     persistent log of every change                           │
└────────────────────────────┬────────────────────────────────┘
                             │ Debezium đọc WAL qua slot
                             ▼
                    ┌─────────────────┐
                    │ Debezium Engine  │
                    │  (trong Kafka    │
                    │   Connect)       │
                    └────────┬─────────┘
                             │ Deserialize & enrich
                             ▼
                    ┌─────────────────┐
                    │  Kafka Topic    │
                    │  (per table)    │
                    └────────┬─────────┘
                             │
                    ┌────────┴─────────┐
                    ▼                  ▼
            ┌──────────────┐  ┌──────────────┐
            │ Sink: Data    │  │ Sink: Search │
            │ Warehouse    │  │ Engine       │
            │ (JDBC/...)   │  │ (ES/...)     │
            └──────────────┘  └──────────────┘
```

---

## 2. Kiến trúc tổng thể

### 2.1 Sơ đồ luồng dữ liệu

```
                    ┌──────────────────────────────────────────────────────┐
                    │                   PRODUCTION ZONE                     │
                    │                                                       │
                    │  ┌──────────────────┐      ┌──────────────────────┐  │
                    │  │  PostgreSQL DB   │      │   Kafka Cluster      │  │
                    │  │  (Primary/Leader) │      │   (KRaft - 3 nodes)  │  │
                    │  │                  │      │                      │  │
                    │  │  WAL ───────────────► │  ┌─────────────────┐  │  │
                    │  │  Replication Slot │      │  │  Topic: CDC     │  │  │
                    │  │  (pgoutput)      │      │  │  Events         │  │  │
                    │  └──────────────────┘      │  └────────┬────────┘  │  │
                    │                             │           │           │  │
                    │                             │  ┌────────▼────────┐  │  │
                    │                             │  │ Kafka Connect   │  │  │
                    │                             │  │ (Debezium Engine)│  │  │
                    │                             │  └─────────────────┘  │  │
                    │                             └──────────────────────┘  │
                    └──────────────────────────────────────────────────────┘
                                          │
                    ┌─────────────────────┴─────────────────────┐
                    ▼                                               ▼
         ┌──────────────────┐                          ┌──────────────────┐
         │   TARGET DB 1     │                          │   TARGET DB 2    │
         │ (Data Warehouse)  │                          │ (Search Engine)  │
         │  PostgreSQL/ES    │                          │  Elasticsearch   │
         └──────────────────┘                          └──────────────────┘
```

### 2.2 Hai chiều sync — Mô hình ứng dụng

```
  Nguồn (Source)                     Kafka                      Đích (Sink)
  ┌─────────────┐               ┌───────────┐             ┌─────────────┐
  │ PostgreSQL  │────CDC──────►│  Kafka    │────Consume──►│ Target DB   │
  │ Nguồn       │   Debezium    │ Topics    │   JdbcSink   │ (cùng hoặc  │
  │ (Primary)   │   Source      │           │   Connector  │  khác loại) │
  └─────────────┘               └───────────┘             └─────────────┘

  Luồng 1: Source Capture (nên dùng)
  Luồng 2: Sink Sync (tùy nhu cầu)
```

---

## 3. Các thành phần và vai trò

### 3.1 PostgreSQL — Nguồn dữ liệu

**Vai trò:** Cung cấp log thay đổi (WAL) cho Debezium đọc.

**Điều kiện bắt buộc:**
- `wal_level` phải = `logical` (hoặc `replica` với PG 13+)
- Cần replication slot (Debezium đăng ký slot để đánh dấu vị trí đã đọc)
- Cần user có quyền REPLICATION

**Cơ chế:**
```
Khi application INSERT/UPDATE/DELETE:
1. PostgreSQL ghi transaction vào WAL (Write-Ahead Log) — file trên disk
2. Replication slot giữ position trong WAL
3. Debezium đọc WAL từ slot → deserialize thành event
4. Event được publish lên Kafka Topic
5. Slot position được cập nhật (prevent WAL bị xóa quá sớm)
```

**Quyền user CDC tối thiểu (principle of least privilege):**
```sql
-- KHÔNG nên grant SUPERUSER hay quyền owner
-- Chỉ cần:
GRANT CONNECT ON DATABASE <db> TO cdc_user;
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
-- Nếu dùng publication:
ALTER PUBLICATION <pub_name> ADD TABLE <table>;
```

### 3.2 Kafka Cluster — Message Broker

**Vai trò:** Nhận, lưu trữ (có persistence) và phân phối change events.

**Mô hình Kafka Connect (dùng trong tài liệu gốc):**

Kafka Connect là một **framework** chạy trong JVM, có 2 loại connector:

| Loại | Vai trò | Ví dụ |
|------|---------|-------|
| **Source Connector** | Đọc từ external source → Kafka | Debezium PostgreSQL Connector |
| **Sink Connector** | Đọc từ Kafka → external target | JDBC Sink Connector, Elasticsearch Sink |

**Topic trong hệ thống CDC:**
```
Topic được tạo tự động bởi Debezium theo format:
  <topic.prefix>.<schema>.<table>

  Ví dụ:
  topic.prefix = "debezium-nds-dev-userprofile"
  topic = "debezium-nds-dev-userprofile.public.NguoiDung"
         = "debezium-nds-dev-userprofile.public.ChucVu"
         = "debezium-nds-dev-userprofile.public.DonVi"
```

**Message schema (JSON với schema embedded):**

Mỗi Kafka message có cấu trúc **envelope** chuẩn Debezium:

```json
{
  "schema": { ... },          // Type definition của các fields
  "payload": {
    "before": { ... },        // Giá trị TRƯỚC thay đổi (null nếu INSERT)
    "after": { ... },         // Giá trị SAU thay đổi (null nếu DELETE)
    "source": {               // Metadata nguồn
      "version": "3.3.1.Final",
      "connector": "postgresql",
      "name": "nds-userprofile",
      "ts_ms": 1765524914260,
      "snapshot": "false",
      "db": "nds_db",
      "schema": "public",
      "table": "NguoiDung",
      "lsn": "0/12345ABC",
      "xmin": null
    },
    "op": "u",                // Loại operation: c=create, u=update, d=delete, r=snapshot
    "ts_ms": 1765524914734    // Timestamp server Debezium nhận event
  }
}
```

**Op codes ý nghĩa:**

| Op | Ý nghĩa | before | after |
|----|---------|--------|-------|
| `c` | INSERT (snapshot) | `null` | row data |
| `r` | READ (snapshot) | `null` | row data |
| `u` | UPDATE | old row | new row |
| `d` | DELETE | row data | `null` |
| `t` | TRUNCATE | — | — |

### 3.3 Debezium Source Connector — CDC Engine

**Vai trò:** Agent chạy trong Kafka Connect, đọc WAL PostgreSQL và publish lên Kafka.

**Cơ chế hoạt động chi tiết:**

```
1. Connector khởi tạo → đăng ký replication slot với PostgreSQL
2. Debezium đọc WAL từ vị trí slot
3. WAL record được deserialize thành change event
4. Event được transform (unwrap tombstone, flatten, ...)
5. Event được publish lên Kafka topic
6. Offset được commit (lưu trong Kafka offset topic)
7. Slot position trong PostgreSQL được cập nhật
```

**Plugin Debezium cho PostgreSQL:**

| Plugin | Yêu cầu | Ưu điểm |
|--------|---------|---------|
| `pgoutput` | PG 10+, không cần extension bên ngoài | Built-in, recommended |
| `decoderbufs` | Cần extension `wal2json` | Hỗ trợ PG < 10 |
| `wal2json` | Cần extension `wal2json` | Hỗ trợ PG < 10 |

→ **Khuyến nghị:** Dùng `pgoutput` (PG 10+).

**Snapshot Mode — Giải thích:**

| Mode | Khi nào chạy | Dùng khi nào |
|------|-------------|--------------|
| `initial` | Chỉ lần đầu, khi slot chưa có offset | ✅ **Production** — 1 lần duy nhất |
| `always` | Mỗi lần connector restart | ⚠️ Chỉ dev — full snapshot gây lag |
| `when_needed` | Khi cần (schema change, recovery) | Advanced production |
| `schema_only` | Không snapshot data, chỉ capture CDC từ đó | Chỉ stream, không backfill |

### 3.4 Kafka Connect Offset — Fault Tolerance

Debezium lưu trạng thái đọc WAL ở **2 nơi** (chiến lược fault-tolerance):

```
┌────────────────────────────────────────────┐
│ Kafka Connect Offset Storage                │
│ (Kafka topic: __consumer_offsets hoặc      │
│  topic riêng: kafka-connect-debezium-offset)│
│                                            │
│ Lưu: slot name + LSN position đã đọc      │
│ Purpose: Debezium biết resume từ đâu       │
└────────────────────────────────────────────┘
                    +
┌────────────────────────────────────────────┐
│ PostgreSQL Replication Slot                  │
│ (trong PostgreSQL)                          │
│                                            │
│ Lưu: confirmed_flush_lsn                    │
│ Purpose: WAL không bị xóa quá sớm bởi PG   │
└────────────────────────────────────────────┘
```

**Điều này quan trọng:** Nếu Debezium chết, nó resume đúng vị trí — không mất event.

### 3.5 JDBC Sink Connector — Đồng bộ ra Target

**Vai trò:** Đọc message từ Kafka topic → INSERT/UPDATE/DELETE vào target database.

**Luồng hoạt động:**

```
Kafka Topic
  │
  ▼ Consumer
┌─────────────────────┐
│ JDBC Sink Connector   │
│                      │
│  1. Deserialize JSON │
│  2. Extract "after"   │  ← Dùng "after" field, bỏ "before"
│  3. Map column name   │
│  4. Generate SQL      │
│  5. Execute to DB     │
└─────────────────────┘
  │
  ▼
Target DB Table
```

**Upsert vs Insert — Quan trọng:**

```json
// INSERT mode: chèn mới, fail nếu PK trùng
"insert.mode": "insert"

// UPSERT mode: insert nếu chưa có, update nếu đã có (dùng PK)
"insert.mode": "upsert"
"pk.mode": "record_key"        // PK lấy từ message key (thường là ID)
"pk.fields": "Id"              // Tên trường PK
```

---

## 4. Debezium message key — Tại sao cần chú ý?

Mỗi Kafka message có **key** (quyết định partition nào nhận message):

```json
// Message Key — thường là primary key của row
{
  "Id": "019AC9BA-CE73-7C58-8E7F-191359F14ECE"
}

// Message Value — toàn bộ envelope
{
  "before": null,
  "after": { "Id": "...", "HoVaTen": "Nguyễn Văn A", ... },
  "source": { ... },
  "op": "c"
}
```

**Vấn đề thường gặp:** Nếu table không có primary key hoặc composite key, Kafka partition theo hash của null → tất cả message đi cùng partition → bottleneck.

**Giải pháp:**
```json
// Khi table không có PK tự nhiên, dùng field khác làm key
"key": "{\"field\": \"$row_id\"}"
// Hoặc tự tạo SMT (Single Message Transform) để extract key
```

---

## 5. Transforms — SMT (Single Message Transform)

SMT dùng để **reshape** message trước khi gửi lên Kafka.

**Các SMT phổ biến:**

| Transform | Mục đích | Dùng khi nào |
|-----------|---------|--------------|
| `ValueToKey` | Chuyển field từ value sang key | Table không có PK tự nhiên |
| `ExtractField` | Trích xuất 1 field làm key/value mới | Simplify message |
| `ReplaceField` | Rename, remove, mask field | Remove sensitive data |
| `InsertField` | Thêm field tĩnh/dynamic (timestamp, ...) | Audit trail |
| `HoistField` | Đưa nested field lên top-level | Flatten structure |
| `unwrap` (Debezium) | Loại bỏ envelope, chỉ lấy payload `after` | Sink expects flat record |

**Transform `unwrap` — Giải thích:**

Mặc định Debezium gửi message dạng envelope đầy đủ (schema + payload). Nhiều sink (đặc biệt là JDBC Sink) cần **flat record** — chỉ có `after`:

```
Before SMT (envelope):
{
  "before": null,
  "after": {"Id": "1", "HoVaTen": "A"},
  "op": "c"
}

After SMT unwrap:
{
  "Id": "1",
  "HoVaTen": "A"
}
```

**Cấu hình SMT cho JDBC Sink (dùng trong production):**
```json
{
  "transforms": "unwrap",
  "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
  "transforms.unwrap.drop.tombstones": "false"
}
```

---

## 6. Data Consistency — Đảm bảo không mất dữ liệu

### 6.1 At-least-once vs Exactly-once

| Mode | Mất event? | Duplicate? | Latency |
|------|-----------|-----------|---------|
| At-least-once (default Debezium) | Không | Có thể có | Thấp |
| Exactly-once | Không | Không | Cao hơn |

**Production recommendation:** `at-least-once` + idempotent sink (`upsert` mode) → đạt hiệu quả tương đương exactly-once mà đơn giản hơn.

### 6.2 Idempotent Sink — Chìa khóa tránh duplicate

JDBC Sink với `insert.mode=upsert` dùng `ON CONFLICT DO UPDATE` (PostgreSQL) hoặc `MERGE` (SQL Server). Điều này đảm bảo:

- Nếu cùng event được gửi 2 lần → kết quả cuối cùng vẫn đúng
- PK là điểm neo — đảm bảo idempotent

---

## 7. Monitoring — Điều bắt buộc trong production

### 7.1 Các metrics cần theo dõi

```
Source Connector Metrics:
├── lag (Delay từ khi DB thay đổi → event lên Kafka)
├── lastOffset (Vị trí WAL đã đọc)
├── totalRecordCount (Tổng events đã gửi)
├── runningTasks (Số task đang chạy)
└── connectorState (RUNNING/FAILED/PAUSED)

PostgreSQL Side:
├── pg_replication_slot_lag (KB/MB lag — slot chưa được consume)
├── wal_files (Số WAL files tồn tại)
└── replication slot active/inactive
```

### 7.2 Alert thresholds

| Metric | Warning | Critical |
|--------|---------|---------|
| Consumer lag | > 10,000 events | > 100,000 events |
| Connector state | — | != RUNNING |
| Task state | — | FAILED |
| Replication slot lag | > 1 GB | > 5 GB |

### 7.3 Healthcheck endpoint

```
Kafka Connect REST API:
  GET /connectors/<name>/status
  GET /connectors/<name>/tasks/0/status
  GET /connectors?expand=status

Debezium metrics (JMX → Prometheus):
  http://<kafka-connect-host>:8083/metrics
```

---

## 8. Xử lý Schema Change — Thêm cột/bảng mới

### Thêm column mới vào table đang CDC:

1. **Đã có Debezium 2.x:** Tự động propagate schema change (với `schema.history.internal.handling=dbc` hoặc `file`)
2. **Debezium 2.x:** Schema change được gửi dạng ALTER event
3. **Sink cần handle:** ALTER TABLE tương ứng phải chạy trên target

### Thêm bảng mới vào CDC:

```json
// Update connector config
"table.include.list": "public.NguoiDung,public.ChucVu,public.DonVi,public.BangMoi"
// Hoặc qua Kafka Connect REST API:
// PUT /connectors/<name>/config
```

### Cảnh báo: Op M từ Debezium 2.x

```
Op = "m" = SCHEMA CHANGE — khi có ALTER TABLE
Sink cần xử lý:
  - JDBC Sink: Tự ALTER TABLE? Cần kiểm tra version
  - Hoặc: Schema registry để enforce schema compatibility
```

---

## 9. Phân biệt Kafka Cluster (KRaft) vs ZooKeeper

| Thành phần | ZooKeeper | KRaft (Kafka 3.5+) |
|-----------|-----------|-------------------|
| Quản lý metadata | ZooKeeper | Kafka internal |
| Quản lý controller | ZooKeeper | Kafka leader node |
| Cài đặt | Phức tạp, cần cluster riêng | Đơn giản, embedded |
| Port | 2181 + nhiều port | Chỉ Kafka port |
| Deprecated | Từ Kafka 3.5+ | ✅ Recommended |

**Khuyến nghị:** Dùng **KRaft** cho production mới (Kafka 3.7+).

---

## 10. Bảng tra cứu nhanh các tham số quan trọng

| Tham số | Giá trị khuyến nghị | Ý nghĩa |
|---------|---------------------|---------|
| `plugin.name` | `pgoutput` | Decoder plugin (PG 10+) |
| `snapshot.mode` | `initial` | Chỉ snapshot lần đầu |
| `slot.name` | Tên duy nhất, không đổi | Replication slot ID |
| `publication.name` | Tên publication | Publication filter |
| `topic.prefix` | Tên môi trường + db | Prefix cho topic name |
| `schema.include.list` | `public` (hoặc schema cụ thể) | Filter schema |
| `table.include.list` | Danh sách bảng cần CDC | Filter table |
| `replication.factor` | `3` | Số bản copy của topic |
| `tasks.max` | `1` (PG source, single-task) | Số parallel tasks |
| `heartbeat.interval.ms` | `10000` | Giữ slot alive khi ít thay đổi |
| `heartbeat.action.query` | `DELETE FROM heartbeat WHERE...` | Xóa heartbeat row |

---

## 11. So sánh các CDC Tool phổ biến

| Tool | Database | Real-time | Schema evolution | Khuyến nghị |
|------|---------|-----------|-----------------|-------------|
| **Debezium** | PostgreSQL, MySQL, MongoDB, SQL Server, Oracle | ✅ | ✅ Native | ✅ **Chọn này** |
| **Maxwell** | MySQL | ✅ | ⚠️ Hạn chế | Không (MySQL only) |
| **Canal** | MySQL | ✅ | ⚠️ Hạn chế | Không (MySQL only) |
| **AWS DMS** | Nhiều DB | ✅ | ⚠️ Limited | Chỉ khi dùng AWS |
| **Striim** | Nhiều DB + SaaS | ✅ | ✅ | Doanh nghiệp lớn |

→ **Debezium là lựa chọn đúng** cho kiến trúc hybrid multi-DB.

---

## 12. Tóm tắt luồng end-to-end

```
[1] App writes to PostgreSQL
         │
         ▼
[2] PostgreSQL WAL records change (with LSN position)
         │
         ▼
[3] Debezium reads WAL via replication slot
         │
         ▼
[4] Debezium deserializes WAL → Change Event
         │
         ▼
[5] Event published to Kafka Topic (<prefix>.<schema>.<table>)
         │
    ┌────┴───────────────────────────┐
    │                                │
    ▼                                ▼
[6a] Consumer App              [6b] JDBC Sink
     (microservice)                 (target DB)
```

---

## 13. Khi nào DÙNG và KHÔNG DÙNG CDC

### Nên dùng CDC khi:
- Cần real-time sync giữa các DB (latency < 1s)
- Không muốn modify application code
- Nguồn data phải remain available 24/7
- Cần capture cả INSERT, UPDATE, DELETE + giá trị trước/sau

### Không nên dùng CDC khi:
- Chỉ cần batch sync (ngày 1-2 lần) → dùng ETL batch thay thế
- Schema rất phức tạp, nhiều JOIN → CDC per-table không đủ
- DB nguồn không hỗ trợ WAL (MongoDB < 3.6 dùng Oplog)
- Cần exactly-once guarantee 100% (CDC vẫn có edge case với DDL)
