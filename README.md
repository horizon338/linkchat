# LinkChat 即时通讯系统

高并发 IM 后端：鉴权、私聊/群聊、消息可靠投递、已读回执、离线同步、分片文件传输；
按房间负载在「直推」与「序号通知 + 客户端增量拉取」之间动态切换；并通过 gRPC 向房间 AI 助手开放消息服务。

> Java 21 · Spring Boot 3.2 · Kafka · Redis · MySQL · WebSocket · gRPC · MinIO · Docker

## 1. 功能概览

- **账号与鉴权**：注册/登录，BCrypt 密码，JWT；REST 使用 Bearer Token，WebSocket 握手使用 `?token=`。
- **私聊 / 群聊**：会话创建、成员校验、会话列表、未读数。
- **消息可靠投递**：请求哈希 + Inbox 唯一索引去重；Kafka 生产端幂等 + `acks=all`；消费端按会话聚合批量入库，失败降级逐条；失败消息进入死信表。
- **推拉协同分发**：Redis 时间桶统计消息速率 + 在线连接数评估房间负载；低负载整包直推，高负载只推 `seq` 通知，客户端按 `seq` 增量拉取，缓存未命中回源 MySQL。
- **连接级批量推送**：每个连接按消息数 / 字节数 / 等待时间攒批，合并为一帧；未 ACK 消息放入连接级 pending map，超时重推，超过重试上限丢弃。
- **已读回执**：读扩散 + 会话水位写扩散；Redis 热值 + Kafka 回填 MySQL；私聊推送回执，群聊只推进水位避免广播风暴；消费端校验水位范围，非法事件进死信。
- **离线同步**：重连后按会话游标批量拉取增量消息。
- **文件传输**：MinIO 预签名直传、分片、断点续传、秒传（同 SHA256）、服务端 compose、SHA256/大小/类型记录、lifecycle 清理过期分片、后台孤儿文件回收。
- **AI 助手 gRPC**：拉取房间上下文、以助手身份发消息（复用完整消息链路）、订阅新消息流。
- **可观测性**：Micrometer + Prometheus 指标，Grafana 面板开箱即用。
- **演示前端**：内置单页聊天客户端 `http://localhost:8080`，支持双账号实时聊天、批量 ACK、断线重连同步。

## 2. 架构

```mermaid
flowchart LR
  C[Web / App Client] -- REST --> API[Spring Boot API]
  C -- WebSocket --> WS[WS Gateway]
  WS --> SEND[MessageService]
  API --> SEND
  SEND -- seq INCR --> R[(Redis)]
  SEND -- publish --> K[(Kafka im.message)]
  K --> CON[Session-level Aggregator]
  CON -- batch insert --> DB[(MySQL)]
  CON -- cache / status --> R
  CON --> DISP[Push/Pull Dispatcher]
  DISP -- full PUSH --> WS
  DISP -- NOTIFY seq --> WS
  C -- pull by seq --> API
  API -- cache miss --> DB
  READ[Read Service] -- watermark --> R
  READ -- im.read --> K
  K --> RC[Read Consumer]
  RC --> DB
  FILE[File Service] -- presign / compose --> M[(MinIO)]
  AI[AI Assistant] -- gRPC --> GRPC[gRPC Server]
  GRPC --> DB
  GRPC --> SEND
```

组件与端口：

| 组件 | 端口 | 说明 |
|---|---|---|
| app | 8080 | REST / WebSocket / 演示前端 / actuator |
| app gRPC | 9090 | AiChatService（含 reflection） |
| MySQL | 3307 → 3306 | 消息、会话、回执、文件、死信（宿主端口避开本机 3306 冲突） |
| Redis | 6379 | seq、消息缓存、在线统计、状态、水位 |
| Kafka | 9092（容器内）/ 9094（宿主机） | 消息、回执、状态及 DLT |
| MinIO | 9000 / 9001 | 对象存储 / 控制台 |
| Prometheus | 9091 → 9090 | 指标抓取 |
| Grafana | 3000 | LinkChat Overview 面板 |

## 3. 核心设计落点

| 能力 | 实现位置 |
|---|---|
| 推拉协同（时间桶速率 + 在线数） | [MessageDispatchService](src/main/java/com/linkchat/message/MessageDispatchService.java)、[MessageCacheService](src/main/java/com/linkchat/message/MessageCacheService.java) |
| 序号分配与缓存回源 | [MessageCacheService](src/main/java/com/linkchat/message/MessageCacheService.java)、[MessageQueryService](src/main/java/com/linkchat/message/MessageQueryService.java) |
| Inbox 去重 + 聚合批量入库 + 逐条降级 | [MessagePersistService](src/main/java/com/linkchat/message/MessagePersistService.java)、[MessageConsumer](src/main/java/com/linkchat/message/MessageConsumer.java) |
| 状态追踪（Redis → Kafka → MySQL） | [MessageStatusService](src/main/java/com/linkchat/message/MessageStatusService.java)、[StatusFlushJob](src/main/java/com/linkchat/message/StatusFlushJob.java)、[StatusConsumer](src/main/java/com/linkchat/message/StatusConsumer.java) |
| 连接级攒批 + pending ACK 重推 | [WsConnection](src/main/java/com/linkchat/ws/WsConnection.java)、[WsFlushLoop](src/main/java/com/linkchat/ws/WsFlushLoop.java) |
| 已读水位 / 私聊回执 / 死信 | [ReadService](src/main/java/com/linkchat/read/ReadService.java)、[ReadConsumer](src/main/java/com/linkchat/read/ReadConsumer.java) |
| 分片上传 / 断点续传 / 秒传 / 回收 | [FileService](src/main/java/com/linkchat/file/FileService.java)、[MinioStorage](src/main/java/com/linkchat/file/MinioStorage.java)、[FileCleanupJob](src/main/java/com/linkchat/file/FileCleanupJob.java) |
| gRPC 消息服务 | [AiChatGrpcService](src/main/java/com/linkchat/grpc/AiChatGrpcService.java)、[ai_chat.proto](src/main/proto/ai_chat.proto) |

更详细的流程、数据模型、Redis key、Kafka topic 与设计取舍见 [docs/architecture.md](docs/architecture.md)。

## 4. 快速启动（Docker）

前置：Docker Desktop / Docker Engine 可用。

```bash
docker compose up -d --build
docker compose logs -f app
```

首次启动会构建镜像并初始化 MySQL 表、Kafka topic、对象存储 bucket/lifecycle 规则。

打开：

- 聊天演示：<http://localhost:8080>
- Grafana：<http://localhost:3000>（admin / admin）
- Prometheus：<http://localhost:9091>
- 对象存储控制台：<http://localhost:9001>（minioadmin / minioadmin123）

> 对象存储说明：官方 MinIO 镜像/二进制在 2026 年已不再公开分发，本项目默认用 S3 兼容的 **RustFS** 承载同一套 MinIO Java SDK 代码（预签名、multipart compose、lifecycle 调用均不变）。如你已有 MinIO 镜像，替换 compose 中的 `objectstore` 服务即可，无需改代码。

演示账号（由 `linkchat.demo.*` 自动种子）：

| 账号 | 密码 | 说明 |
|---|---|---|
| alice | 123456 | 默认与 bob 有私聊、在「LinkChat 体验群」中 |
| bob | 123456 | 同上 |
| ai | 123456 | AI 助手账号，已在体验群中 |

验证实时推送：两个浏览器窗口分别以 alice、bob 登录（可用普通窗口 + 隐身窗口），进入「LinkChat 体验群」或私聊互发消息，观察 WebSocket 推送、批量 ACK、已读回执。

接口示例：

```bash
BASE=http://localhost:8080
TOKEN=$(curl -s -X POST $BASE/api/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"123456"}' | jq -r '.data.token')

curl -s $BASE/api/conversations -H "Authorization: Bearer $TOKEN" | jq

curl -s -X POST $BASE/api/conversations/1/messages \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"clientMsgId":"demo-1","type":"TEXT","content":"hello"}' | jq
```

WebSocket 连接：`ws://localhost:8080/ws?token=<JWT>`，帧协议见 [docs/protocol.md](docs/protocol.md)。

## 5. 目录结构

```text
src/main/java/com/linkchat
├── auth            注册/登录/JWT
├── common          统一响应、异常、拦截器、Redis key、Snowflake
├── config          配置属性、Web/MVC/MinIO、演示数据、序列预热
├── conversation    会话与成员
├── message         发送、Kafka 消费、聚合入库、缓存、分发、状态
├── read            已读水位、回执消费
├── file            分片上传、预签名、compose、回收
├── ws              WebSocket 连接、攒批、ACK 重推、心跳
├── grpc            AI 助手 gRPC
├── kafka           topics、DLT、错误处理
└── metrics         Prometheus 指标
src/main/proto      ai_chat.proto
src/main/resources  application.yml、static/index.html
deploy/             MySQL 初始化、Prometheus、Grafana
loadtest/           k6 与 Go 压测器
docs/               架构、协议、API 文档
```

## 6. 本地开发（中间件 Docker，应用本机运行）

```bash
# 只启动中间件
docker compose up -d mysql redis kafka objectstore

# 本机运行应用（JDK 21；Maven Wrapper 会自动下载 Maven）
MYSQL_PORT=3307 KAFKA_BOOTSTRAP_SERVERS=localhost:9094 ./mvnw spring-boot:run
```

默认配置已指向 localhost（MySQL 宿主端口 **3307**、Redis 6379、对象存储 9000），Kafka 宿主机监听 **9094**。若使用 IDE，等价设置：
`MYSQL_PORT=3307`、`KAFKA_BOOTSTRAP_SERVERS=localhost:9094`。

构建与测试：

```bash
./mvnw -B test
./mvnw -B -DskipTests package
MYSQL_PORT=3307 KAFKA_BOOTSTRAP_SERVERS=localhost:9094 java -jar target/linkchat-1.0.0.jar
```

注意：MySQL 初始化脚本仅在数据卷首次创建时执行；重置数据需显式删除卷（`docker compose down -v`，会丢失数据）。

## 7. gRPC（AI 助手）

服务定义：[ai_chat.proto](src/main/proto/ai_chat.proto)

- `GetRecentMessages(conversationId, limit)`：读取房间最近消息（AI 必须为会话成员）。
- `SendMessage(conversationId, content, clientMsgId?)`：AI 以 `ai` 用户身份发消息，完整走 seq → Kafka → 入库 → 推送链路。
- `WatchMessages(conversationId, afterSeq)`：server streaming，持续推送新消息（轮询 500ms，支持取消）。

调试（需安装 grpcurl）：

```bash
grpcurl -plaintext localhost:9090 list
grpcurl -plaintext -d '{"conversation_id": 3, "limit": 20}' \
  localhost:9090 linkchat.ai.AiChatService/GetRecentMessages
```

## 8. 压测

提供两套压测器，均会自动注册用户、建群、建 WS 连接、发送消息并统计 **发送 → SEND_ACK** 延迟与 ACK 率：

```bash
# k6
k6 run -e BASE_URL=http://localhost:8080 -e WS_URL=ws://localhost:8080 \
  -e USERS=50 -e RAMP_SECONDS=30 -e HOLD_SECONDS=120 loadtest/k6/ws_load.js

# Go
cd loadtest/go-loadgen
go mod download
go run . -base http://localhost:8080 -users 100 -duration 60s -interval 1000ms
```

打高负载「通知模式」时，可降低阈值启动应用，例如：

```bash
java -jar target/linkchat-1.0.0.jar \
  --linkchat.push.rate-threshold=5 \
  --linkchat.push.online-threshold=10
```

（使用命令行参数避免环境变量与连字符命名的绑定歧义。）

**实测数据需在目标机器上运行后填写**；k6 阈值默认要求 P95 < 500ms。仓库不内置虚构的压测结果。

### 本机冒烟压测记录（2026-12-14）

环境：Windows 11 + Docker Desktop；应用本机 JVM 单实例；MySQL / Redis / Kafka / RustFS 容器；
k6 v2.4.0；10 VUs、每 500ms 发一条、单群、20s 连接窗口（约 45s 一轮）。

- SEND → SEND_ACK：**P95 313.85ms，P99 330.16ms**
- ACK 率：**100%**（684/684）
- HTTP 请求失败：0/861
- 该轮消息速率跨越阈值，同时出现 full push 与 NOTIFY 拉取

这只是本机小规模冒烟数据，不构成容量结论；换机器/规模后需重新测试。

### 功能冒烟测试（Node 22+）

```bash
# 实时推送、批量 ACK、未 ACK 重推、已读回执
node scripts/ws_smoke_test.mjs

# 分片上传、presigned PUT、compose、断点续传、秒传、下载校验、附件消息
node scripts/file_smoke_test.mjs

# 推拉协同：以阈值 0 启动后验证 NOTIFY + 客户端拉取
java -jar target/linkchat-1.0.0.jar \
  --linkchat.push.rate-threshold=0 --linkchat.push.online-threshold=0
node scripts/push_pull_smoke_test.mjs
```

## 9. 可观测指标

`GET /actuator/prometheus`，Grafana 面板 `LinkChat Overview`：

- `im_ws_connections`：在线 WS 连接数
- `im_messages_published_total` / `im_messages_persisted_total`：生产 / 入库速率
- `im_publish_latency_seconds`：Kafka 生产延迟（含 p95/p99 直方图）
- `im_consumer_persist_latency_seconds`、`im_consumer_batch_size`：消费聚合入库
- `im_push_total{mode="full|notify"}`：推拉决策分布
- `im_dedup_hits_total`、`im_batch_fallback_total`
- `im_ws_ack_retries_total`、`im_ws_ack_dropped_total`
- `im_dead_letters_total`

## 10. 设计边界与后续演进

- **WebSocket 连接注册表在进程内**：单实例部署直接工作；多实例需要网关路由，或通过 Redis pub/sub 把跨节点推送转发到持有连接的节点，推拉决策与连接攒批逻辑可原样复用。
- **seq 依赖 Redis**：使用 Lua 保护未初始化计数器，Redis 重启后按 MySQL `MAX(seq)` 重建，应用启动时会预热；Redis 开启 AOF。极端情况下 Redis 数据丢失且集群内并发发送，可能产生 seq 空洞（消息仍可通过 DLT 追溯）。
- **群聊已读只推进水位**：不广播逐人回执，避免群规模放大；如需群已读人数，应增加聚合统计而非回执风暴。
- **Presign URL 使用公开端点**：`MINIO_PUBLIC_ENDPOINT` 必须浏览器可达；Docker 内应用走 `objectstore:9000`，签名使用 `localhost:9000`。
- **对象存储兼容性**：代码基于 MinIO Java SDK / S3 API；compose 默认 RustFS 以规避 MinIO 官方镜像停止分发的问题。客户端显式设置 `MINIO_REGION`（默认 `us-east-1`），避免签名阶段查询 region；`lifecycle` 配置在启动时通过 SDK 写入，若后端不支持该 API 会告警并跳过，孤儿分片仍可由清理任务兜底。
- **AI 助手需加入会话**：gRPC 读写都做成员校验；体验群默认已包含 `ai`。
- **文件 SHA256 由客户端上报**：服务端记录大小并在 compose 后校验大小；如需强校验可在 complete 后流式复核哈希。
- **演示前端仅覆盖文本消息**：图片/文件通过 REST 分片上传接口使用，消息发送支持 `IMAGE/FILE` 类型。

## 11. 验收清单（本机已执行）

- [x] `./mvnw -B test` 通过（2 个单元测试）
- [x] Maven 编译打包通过
- [x] `docker compose up -d --build` 全栈启动，`/actuator/health` 为 UP
- [x] 双端 WS 实时收发、批量 ACK（5 条消息合并为 1 个 PUSH 帧）
- [x] 未 ACK 自动重推（第二连接 5s 后收到重复投递）
- [x] 已读回执（私聊 RECEIPT + 水位持久化）
- [x] 高负载 NOTIFY 后客户端按 seq 增量拉取
- [x] 非法消息归档到 `im_dead_letter` 并计数
- [x] 分片上传 / presigned PUT / compose / 断点续传 / 秒传 / 下载 SHA256 校验
- [x] Grafana 面板、Prometheus 抓取目标 UP
- [x] gRPC reflection 列出服务；GetRecentMessages / SendMessage / WatchMessages 调通
- [x] k6 与 Go 压测器编译、运行通过

测试产生的演示消息保留在 Docker volume 中；需要干净数据时可显式重建数据卷。
