**DEVOPSCDC CDC PostgreSQL sử dụng Debezium Kafka**

1 **Architect**



2 **Cài đặt PostgreSQL và kích hoạt CDC**

2.1 **Cài đặt PostgreSQL**

- File ***docker-compose.yml*** mẫu

YAML  
services:  
db:  
image: postgres:18  
ports:  
 5432:5432  
restart: always  
shm_size: 128mb  
environment:  
POSTGRES_PASSWORD: password

2.2 **Khởi tạo user kết nối Database**

- Login vào server sử dụng user ***postgres*** và password đã cấu hình như trên

SQL  
CREATE DATABASE nds_dev_userprofile OWNER nds;

- Khởi tạo User Owner riêng gán vào DB để tránh dùng Super Account (SA)

SQL  
CREATE USER kafka WITH LOGIN PASSWORD 'kafka_replica123';  
ALTER USER kafka WITH REPLICATION;  
  
// Grant owner privileges to kafka user  
GRANT nds TO kafka;

3 **Cài đặt Kafka Debezium**

3.1 **Cài đặt ZooKeeper + Kafka + Debezium + KafkaUI**

- File docker-compose.yaml

YAML  
services:  
## ZOOKEEPER  
zookeeper:  
image: bitnamilegacy/zookeeper:3.9.3  
container_name: zookeeper  
environment:  
 ALLOW_ANONYMOUS_LOGIN=yes  
 ZOO_PORT_NUMBER=2181  
volumes:  
 zoo_data:/bitnami  
  
## KAFKA  
kafka:  
image: bitnamilegacy/kafka:3.3.2  
container_name: kafka  
environment:  
 KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181  
 KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT  
 KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,PLAINTEXT_HOST://:29092  
 KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092  
 ALLOW_PLAINTEXT_LISTENER=yes  
 KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=true  
ports:  
 "9092:9092"  
 "29092:29092"  
depends_on:  
 zookeeper  
volumes:  
 kafka_data:/bitnami  
  
## KAFKA UI  
kafka-ui:  
image: docker.redpanda.com/redpandadata/console:latest  
container_name: kafka-ui  
depends_on:  
 kafka  
ports:  
 "8080:8080" # Web UI  
environment:  
CONFIG_FILEPATH: /config.yaml  
volumes:  
 ./config.yaml:/config.yaml  
  
## KAFKA CONNECT BY DEBEZIUM  
debezium:  
image: quay.io/debezium/connect:3.3.1  
environment:  
BOOTSTRAP_SERVERS: kafka:9092  
GROUP_ID: kafka-connect-debezium  
CONFIG_STORAGE_TOPIC: kafka-connect-debezium-config  
OFFSET_STORAGE_TOPIC: kafka-connect-debezium-offset  
STATUS_STORAGE_TOPIC: kafka-connect-debezium-status  
CONNECT_KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter  
CONNECT_VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter  
ports:  
 8083:8083  
depends_on:  
 kafka

- File config cho Kafka-ui: ***config.yaml***

YAML  
kafka:  
brokers:  
 kafka:9092  
kafkaConnect:  
enabled: true  
clusters:  
 name: debezium  
url: [http://debezium:8083](http://debezium:8083)

- Start stack bằng command: ***docker compose up -d***
- Truy cập web [http://127.0.0.1:8080](http://127.0.0.1:8080)



3.2 **Cấu hình Kafka Connect để sync data từ DB vào Kafka**

3.2.1 **Vào Menu quản lý Connect**



3.2.2 **Chọn *Create Connector* và chọn *SQL Server* để khởi tạo kết nối tới SQL Server**



3.2.3 **Chuyển sang Form JSON để tham khảo các cấu hình định sẵn**



3.2.4 **Cấu hình lại kết nối theo mẫu như sau**

JSON  
{  
"name": "debezium-nds-dev-userprofile",  
"autoReconnect": "true",  
"connector.class": "io.debezium.connector.postgresql.PostgresConnector",  
"database.dbname": "nds_dev_userprofile",  
"database.hostname": "192.168.1.84",  
"database.password": "kafka_replica123",  
"database.port": "32000",  
"database.user": "kafka",  
"decimal.handling.mode": "double",  
"key.converter": "org.apache.kafka.connect.json.JsonConverter",  
"key.converter.schemas.enable": "true",  
"plugin.name": "pgoutput",  
"publication.autocreate.mode": "filtered",  
"schema.include.list": "public",  
"slot.name": "debeziumndsdevuserprofile04",  
"snapshot.delay.ms": "0",  
"snapshot.fetch.size": "1000",  
"snapshot.lock.timeout.ms": "10000",  
"snapshot.locking.mode": "none",  
"snapshot.max.threads": "1",  
"snapshot.mode": "always",  
"table.include.list": "public.NguoiDung,public.ChucVu,public.DonVi",  
"tasks.max": "1",  
"tombstones.on.delete": "false",  
"topic.creation.default.partitions": "1",  
"topic.creation.default.replication.factor": "1",  
"topic.creation.enable": "true",  
"topic.prefix": "debezium-nds-dev-userprofile",  
"transforms.unwrap.drop.tombstones": "false",  
"value.converter": "org.apache.kafka.connect.json.JsonConverter",  
"value.converter.schemas.enable": "true"  
}

3.2.5 **Kết quả sau khi tạo Connector thành công**





- Ví dụ Value của 1 Record sinh ra trong Kafka

JSON  
{  
"schema": {  
"type": "struct",  
"fields":   
{  
"type": "struct",  
"fields":   
{  
"type": "string",  
"optional": false,  
"field": "Id"  
},  
{  
"type": "string",  
"optional": true,  
"field": "VaiTro"  
},  
{  
"type": "string",  
"optional": true,  
"field": "AnhDaiDien"  
},  
{  
"type": "string",  
"optional": false,  
"field": "DonViId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "ChucVuId"  
},  
{  
"type": "string",  
"optional": false,  
"field": "HoVaTen"  
},  
{  
"type": "int64",  
"optional": true,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "NgaySinh"  
},  
{  
"type": "string",  
"optional": true,  
"field": "QuocTichId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DanTocId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "SdtCoDinh"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DiDong"  
},  
{  
"type": "string",  
"optional": false,  
"field": "GioiTinhId"  
},  
{  
"type": "string",  
"optional": false,  
"field": "Email"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DiaChi"  
},  
{  
"type": "string",  
"optional": true,  
"field": "TinhThanhPhoId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "PhuongXaId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DiaChiCu"  
},  
{  
"type": "string",  
"optional": true,  
"field": "TinhThanhPhoCuId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "PhuongXaCuId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "SoGiayTo"  
},  
{  
"type": "int64",  
"optional": true,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "NgayCap"  
},  
{  
"type": "string",  
"optional": true,  
"field": "NoiCap"  
},  
{  
"type": "boolean",  
"optional": false,  
"field": "TrangThai"  
},  
{  
"type": "string",  
"optional": false,  
"field": "Username"  
},  
{  
"type": "int64",  
"optional": true,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "DeletedAt"  
},  
{  
"type": "boolean",  
"optional": false,  
"field": "IsDeleted"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DeletedBy"  
},  
{  
"type": "string",  
"optional": true,  
"field": "LyDoXoa"  
},  
{  
"type": "string",  
"optional": true,  
"field": "LyDoDatLaiMatKhau"  
},  
{  
"type": "int64",  
"optional": false,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "CreatedAt"  
},  
{  
"type": "string",  
"optional": false,  
"field": "CreatedBy"  
},  
{  
"type": "int64",  
"optional": false,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "ModifiedAt"  
},  
{  
"type": "string",  
"optional": false,  
"field": "ModifiedBy"  
},  
{  
"type": "string",  
"optional": true,  
"field": "TenantId"  
},  
{  
"type": "int32",  
"optional": false,  
"default": 0,  
"field": "RowVersion"  
}  
,  
"optional": true,  
"name": "nds-develop-userprofile.nds_dev_userprofile.dbo.NguoiDung.Value",  
"field": "before"  
},  
{  
"type": "struct",  
"fields":   
{  
"type": "string",  
"optional": false,  
"field": "Id"  
},  
{  
"type": "string",  
"optional": true,  
"field": "VaiTro"  
},  
{  
"type": "string",  
"optional": true,  
"field": "AnhDaiDien"  
},  
{  
"type": "string",  
"optional": false,  
"field": "DonViId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "ChucVuId"  
},  
{  
"type": "string",  
"optional": false,  
"field": "HoVaTen"  
},  
{  
"type": "int64",  
"optional": true,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "NgaySinh"  
},  
{  
"type": "string",  
"optional": true,  
"field": "QuocTichId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DanTocId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "SdtCoDinh"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DiDong"  
},  
{  
"type": "string",  
"optional": false,  
"field": "GioiTinhId"  
},  
{  
"type": "string",  
"optional": false,  
"field": "Email"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DiaChi"  
},  
{  
"type": "string",  
"optional": true,  
"field": "TinhThanhPhoId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "PhuongXaId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DiaChiCu"  
},  
{  
"type": "string",  
"optional": true,  
"field": "TinhThanhPhoCuId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "PhuongXaCuId"  
},  
{  
"type": "string",  
"optional": true,  
"field": "SoGiayTo"  
},  
{  
"type": "int64",  
"optional": true,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "NgayCap"  
},  
{  
"type": "string",  
"optional": true,  
"field": "NoiCap"  
},  
{  
"type": "boolean",  
"optional": false,  
"field": "TrangThai"  
},  
{  
"type": "string",  
"optional": false,  
"field": "Username"  
},  
{  
"type": "int64",  
"optional": true,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "DeletedAt"  
},  
{  
"type": "boolean",  
"optional": false,  
"field": "IsDeleted"  
},  
{  
"type": "string",  
"optional": true,  
"field": "DeletedBy"  
},  
{  
"type": "string",  
"optional": true,  
"field": "LyDoXoa"  
},  
{  
"type": "string",  
"optional": true,  
"field": "LyDoDatLaiMatKhau"  
},  
{  
"type": "int64",  
"optional": false,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "CreatedAt"  
},  
{  
"type": "string",  
"optional": false,  
"field": "CreatedBy"  
},  
{  
"type": "int64",  
"optional": false,  
"name": "org.apache.kafka.connect.data.Timestamp",  
"version": 1,  
"field": "ModifiedAt"  
},  
{  
"type": "string",  
"optional": false,  
"field": "ModifiedBy"  
},  
{  
"type": "string",  
"optional": true,  
"field": "TenantId"  
},  
{  
"type": "int32",  
"optional": false,  
"default": 0,  
"field": "RowVersion"  
}  
,  
"optional": true,  
"name": "nds-develop-userprofile.nds_dev_userprofile.dbo.NguoiDung.Value",  
"field": "after"  
},  
{  
"type": "struct",  
"fields":   
{  
"type": "string",  
"optional": false,  
"field": "version"  
},  
{  
"type": "string",  
"optional": false,  
"field": "connector"  
},  
{  
"type": "string",  
"optional": false,  
"field": "name"  
},  
{  
"type": "int64",  
"optional": false,  
"field": "ts_ms"  
},  
{  
"type": "string",  
"optional": true,  
"name": "io.debezium.data.Enum",  
"version": 1,  
"parameters": {  
"allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"  
},  
"default": "false",  
"field": "snapshot"  
},  
{  
"type": "string",  
"optional": false,  
"field": "db"  
},  
{  
"type": "string",  
"optional": true,  
"field": "sequence"  
},  
{  
"type": "int64",  
"optional": true,  
"field": "ts_us"  
},  
{  
"type": "int64",  
"optional": true,  
"field": "ts_ns"  
},  
{  
"type": "string",  
"optional": false,  
"field": "schema"  
},  
{  
"type": "string",  
"optional": false,  
"field": "table"  
},  
{  
"type": "string",  
"optional": true,  
"field": "change_lsn"  
},  
{  
"type": "string",  
"optional": true,  
"field": "commit_lsn"  
},  
{  
"type": "int64",  
"optional": true,  
"field": "event_serial_no"  
}  
,  
"optional": false,  
"name": "io.debezium.connector.sqlserver.Source",  
"version": 1,  
"field": "source"  
},  
{  
"type": "struct",  
"fields":   
{  
"type": "string",  
"optional": false,  
"field": "id"  
},  
{  
"type": "int64",  
"optional": false,  
"field": "total_order"  
},  
{  
"type": "int64",  
"optional": false,  
"field": "data_collection_order"  
}  
,  
"optional": true,  
"name": "event.block",  
"version": 1,  
"field": "transaction"  
},  
{  
"type": "string",  
"optional": false,  
"field": "op"  
},  
{  
"type": "int64",  
"optional": true,  
"field": "ts_ms"  
},  
{  
"type": "int64",  
"optional": true,  
"field": "ts_us"  
},  
{  
"type": "int64",  
"optional": true,  
"field": "ts_ns"  
}  
,  
"optional": false,  
"name": "nds-develop-userprofile.nds_dev_userprofile.dbo.NguoiDung.Envelope",  
"version": 2  
},  
"payload": {  
"before": {  
"Id": "C951C5B6-F79B-4BC3-ADB2-B131A4BD90E1",  
"VaiTro": null,  
"AnhDaiDien": null,  
"DonViId": "019AC9BA-CE73-7C58-8E7F-191359F14ECE",  
"ChucVuId": null,  
"HoVaTen": "Nguyễn Thị Duyên",  
"NgaySinh": null,  
"QuocTichId": null,  
"DanTocId": null,  
"SdtCoDinh": null,  
"DiDong": null,  
"GioiTinhId": "019A3335-3552-70E5-AB12-BCCECB65D88F",  
"Email": "[nds01@gmail.com](mailto:nds01@gmail.com)",  
"DiaChi": null,  
"TinhThanhPhoId": null,  
"PhuongXaId": null,  
"DiaChiCu": null,  
"TinhThanhPhoCuId": null,  
"PhuongXaCuId": null,  
"SoGiayTo": null,  
"NgayCap": null,  
"NoiCap": null,  
"TrangThai": false,  
"Username": "duyennt01",  
"DeletedAt": null,  
"IsDeleted": false,  
"DeletedBy": null,  
"LyDoXoa": null,  
"LyDoDatLaiMatKhau": null,  
"CreatedAt": 1764387675311,  
"CreatedBy": "7A6BA46E-D55F-4C5F-82C0-56C125FB56AE",  
"ModifiedAt": 1764387675311,  
"ModifiedBy": "7A6BA46E-D55F-4C5F-82C0-56C125FB56AE",  
"TenantId": null,  
"RowVersion": 720882188  
},  
"after": {  
"Id": "C951C5B6-F79B-4BC3-ADB2-B131A4BD90E1",  
"VaiTro": null,  
"AnhDaiDien": null,  
"DonViId": "019AC9BA-CE73-7C58-8E7F-191359F14ECE",  
"ChucVuId": null,  
"HoVaTen": "Nguyễn Thị Duyên",  
"NgaySinh": null,  
"QuocTichId": null,  
"DanTocId": null,  
"SdtCoDinh": null,  
"DiDong": null,  
"GioiTinhId": "019A3335-3552-70E5-AB12-BCCECB65D88F",  
"Email": "[nds01@gmail.com](mailto:nds01@gmail.com)",  
"DiaChi": null,  
"TinhThanhPhoId": null,  
"PhuongXaId": null,  
"DiaChiCu": null,  
"TinhThanhPhoCuId": null,  
"PhuongXaCuId": null,  
"SoGiayTo": null,  
"NgayCap": null,  
"NoiCap": null,  
"TrangThai": false,  
"Username": "duyennt01",  
"DeletedAt": 1765524914208,  
"IsDeleted": true,  
"DeletedBy": null,  
"LyDoXoa": "sss",  
"LyDoDatLaiMatKhau": null,  
"CreatedAt": 1764387675311,  
"CreatedBy": "7A6BA46E-D55F-4C5F-82C0-56C125FB56AE",  
"ModifiedAt": 1765524914209,  
"ModifiedBy": "7A6BA46E-D55F-4C5F-82C0-56C125FB56AE",  
"TenantId": null,  
"RowVersion": 223084426  
},  
"source": {  
"version": "3.3.1.Final",  
"connector": "sqlserver",  
"name": "nds-develop-userprofile",  
"ts_ms": 1765524914260,  
"snapshot": "false",  
"db": "nds_dev_userprofile",  
"sequence": null,  
"ts_us": 1765524914260000,  
"ts_ns": 1765524914260000000,  
"schema": "dbo",  
"table": "NguoiDung",  
"change_lsn": "00000032:00001275:0002",  
"commit_lsn": "00000032:00001275:0003",  
"event_serial_no": 2  
},  
"transaction": null,  
"op": "u",  
"ts_ms": 1765524914734,  
"ts_us": 1765524914734523,  
"ts_ns": 1765524914734524000  
}  
}

3.3 **Cấu hình Kafka Connect để sync từ Kafka vào DB**

3.3.1 **Khởi tạo DB , User trên DB cần đồng bộ tới**

3.3.2 **Vào tạo Connector mới sử dụng JDBCSink**



- Cấu hình JSON tham khảo



3.3.3 **Cấu hình lại JDBC theo mẫu sau**

JSON  
{  
"autoReconnect": "true",  
"connector.class": "io.debezium.connector.postgresql.PostgresConnector",  
"database.dbname": "nds_dev_userprofile",  
"database.hostname": "192.168.1.84",  
"database.password": "o3SqKqci8i9Fp39",  
"database.port": "32000",  
"database.user": "nds",  
"decimal.handling.mode": "double",  
"key.converter": "org.apache.kafka.connect.json.JsonConverter",  
"key.converter.schemas.enable": "true",  
"name": "debezium-nds-dev-userprofile",  
"plugin.name": "pgoutput",  
"publication.autocreate.mode": "filtered",  
"schema.include.list": "public",  
"slot.name": "debzuserprofile",  
"snapshot.delay.ms": "0",  
"snapshot.fetch.size": "1000",  
"snapshot.lock.timeout.ms": "10000",  
"snapshot.locking.mode": "none",  
"snapshot.max.threads": "1",  
"snapshot.mode": "always",  
"table.include.list": "userprofile.NguoiDung,userprofile.ChucVu,userprofile.DonVi",  
"tasks.max": "1",  
"tombstones.on.delete": "false",  
"topic.creation.default.partitions": "1",  
"topic.creation.default.replication.factor": "1",  
"topic.creation.enable": "true",  
"topic.prefix": "debezium-nds-dev-userprofile",  
"transforms.unwrap.drop.tombstones": "false",  
"value.converter": "org.apache.kafka.connect.json.JsonConverter",  
"value.converter.schemas.enable": "true"  
}

3.3.4 **Kiểm tra trạng thái các connector**

- Đảm bảo ở trạng thái Running
- Tasks 1/1 hoặc (x/x luôn phải bằng nhau)



- Kiểm tra dữ liệu đã đồng bộ sang được database

4 **Tài liệu tham khảo**

- Debezium PostgreSQL: [https://debezium.io/documentation/reference/stable/connectors/postgresql.html](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- Database Mapping Data: [https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-data-types](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-data-types)
- Debezium JDBC: [https://debezium.io/documentation/reference/stable/connectors/jdbc.html](https://debezium.io/documentation/reference/stable/connectors/jdbc.html)
- Kafka Connect Hub: [https://www.confluent.io/hub/](https://www.confluent.io/hub/) ***(nếu dùng Kafka Connect của Confluent và cần thêm các Plugin khác liên quan tới Tranform)***
- Kafka Connect API: <[https://docs.confluent.io/platform/current/connect/referen](https://docs.confluent.io/platform/current/connect/referen)

