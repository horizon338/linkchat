# LinkChat 架构设计

## 1. 目标与约束

- 单条消息 **不丢、不重**：Kafka 幂等生产 + `acks=all`，消费端 Inbox 唯一索引去重，失败走 DLT / 死信表。
- **高并发大房间不广播写放大**：按房间负载在直推与通知之间切换；通知模式下客户端按 `seq` 拉取。
- **可恢复**：离线用户重连按游标增量同步；WS 未 ACK 推送会重试；Redis 缓存 miss 回源 MySQL。
- **可观测**：每个关键阶段有 Prometheus 指标。
- 部署形态：单实例应用（WS 注册表进程内）+ Docker 中间件；多实例演进路径见 §9。

## 2. 组件与数据流

```mermaid
flowchart TB
  subgraph Client
    UI[Web demo / App]
  end
  subgraph Spring Boot
    REST[REST Controllers]
    WS[WebSocket Gateway]
    SVC[MessageService]
    AGG[MessageConsumer / Aggregator]
    DISP[MessageDispatchService]
    CACHE[MessageCacheService]
    READ[ReadService]
    STATUS[StatusFlushJob]
    FILE[FileService]
    GRPC[AiChatGrpcService]
  end
  DB[(MySQL)]
  R[(Redis)]
  K[(Kafka)]
  M[(MinIO)]

  UI -- HTTP --> REST
  UI -- WS frames --> WS
  REST --> SVC
  WS --> SVC
  SVC -- seq INCR --> CACHE
  SVC -- publish im.message --> K
  K --> AGG
  AGG -- batch insert --> DB
  AGG -- write cache/status --> R
  AGG --> DISP
  DISP -- PUSH / NOTIFY --> WS
  UI -- GET messages afterSeq --> REST
  REST --> CACHE
  CACHE -- miss --> DB
  READ -- watermark --> R
  READ -- im.read --> K
  K --> READ
  READ -- upsert --> DB
  GRPC --> SVC
  GRPC -- context query --> DB
  FILE -- presign / compose --> M
  STATUS -- im.message.status --> K
  K --> STATUS
```

## 3. 消息发送链路

```mermaid
sequenceDiagram
  participant C as Client
  participant A as API/WS
  participant R as Redis
  participant K as Kafka
  participant P as Consumer
  participant D as MySQL
  participant W as WS Gateway

  C->>A: SEND / POST messages (clientMsgId)
  A->>A: 成员校验、内容校验、附件校验
  A->>R: 查 dedup ack 缓存
  A->>R: INCR conv:{id}:seq
  A->>R: HSET status SENDING
  A->>K: publish im.message (key=conversationId)
  K-->>A: broker ack
  A-->>C: SEND_ACK {messageId, seq}
  K->>P: batch poll (≤200)
  P->>P: 按 conversationId 聚合
  P->>D: 事务批量写 inbox + message + 会话水位
  alt 批量失败
    P->>D: 逐条事务降级
    P->>D: 单条失败写 dead letter
  end
  P->>R: ZADD 消息缓存、更新 last_seq、status SENT
  P->>W: 推拉决策
  alt 低负载
    W-->>C: PUSH 完整消息
    C-->>W: ACK ids
    W->>R: status DELIVERED
  else 高负载
    W-->>C: NOTIFY {conversationId, latestSeq}
    C->>A: GET messages?afterSeq=...
    A->>R: 读缓存
    A->>D: 缓存未命中回源
    A-->>C: 增量消息
  end
```

### 3.1 序号分配

- 每个会话一个 Redis 计数器 `conv:{id}:seq`，`INCR` 保证单会话内严格递增。
- Lua 脚本只在 key 存在时 `INCR`，否则返回 -1；初始化时读取 MySQL `MAX(seq)` 并 `SET NX`，避免 Redis 重启后计数器归零导致唯一键冲突。
- 应用启动预热所有会话计数（`SequenceWarmupRunner`）；Redis 开启 AOF。
- Kafka key 使用 `conversationId`，同一会话的消息落在同一分区，顺序与 seq 一致。

### 3.2 请求哈希 + Inbox 去重

- 发送端计算 `requestHash = SHA256(senderId|clientMsgId)`，随事件进入 Kafka。
- 消费端在**同一事务**中先写 `im_message_inbox`（`request_hash` 唯一），再写 `im_message`，并更新 `im_conversation.last_seq`。
- Kafka at-least-once 重投时，inbox 已存在即跳过，不会重复推送。
- `im_message` 另有 `(sender_id, client_msg_id)` 唯一索引做第二道防线。
- 重试/重复发送在发送端还有 Redis `dedup:ack:{userId}:{clientMsgId}` 快速返回上次 ACK。

### 3.3 会话级聚合与逐条降级

- 消费端一次 poll 的消息按 `conversationId` 分组，每组一个事务批量写入。
- 批量异常时逐条调用 `persistOne`，单条异常写 `im_dead_letter` 后继续；若死信表也不可用，异常抛回容器触发 Kafka 重试，最终进入 DLT topic。
- 只有**实际插入成功**的消息才更新缓存、状态、触发推送，避免重复推送。

### 3.4 状态追踪

| 阶段 | 存储 | 后续 |
|---|---|---|
| SENDING | Redis `status:conv:{id}` | 仅进程内可见，DB 插入时直接写 SENT |
| SENT | DB 插入即 SENT；Redis 同步 | — |
| DELIVERED | 客户端 ACK 后写 Redis hash + dirty set | `StatusFlushJob` 每 2s RENAME 抽取，发 `im.message.status`，`StatusConsumer` 批量单调更新 DB |
| READ | 已读水位表 | 由 `im_read_receipt` 表示，不逐条回写 |

`UPDATE ... WHERE FIELD(status,...) < FIELD(:status,...)` 保证乱序/延迟状态事件不会让状态回退。

## 4. 推拉协同

每个会话在 Redis 中用 10s 时间桶记录消息量（保留 6 个桶 = 60s 窗口）：

```
rate = Σ stats:conv:{id}:msgs:{bucket_i}
online = 在线成员数（去重用户，进程内注册表）
pullMode = rate >= rate-threshold
        || online >= online-threshold
        || rate * online >= load-product-threshold
```

- **低负载**：对每位在线接收者直推完整消息；发送者不回推（本地回显）。
- **高负载**：只向在线成员发送 `NOTIFY {conversationId, latestSeq}`；客户端调用增量接口拉取。
- 两种模式都会写消息缓存与 `last_seq`，拉取路径不受推送模式影响。

## 5. 连接级批量推送与 ACK

- 每个连接维护出站队列；`WsFlushLoop` 每 20ms 扫描：
  - 队列消息数 ≥ `batch-max-messages`，或
  - 累计字节 ≥ `batch-max-bytes`，或
  - 距最后入队 ≥ `batch-flush-interval-ms`
  时触发 flush，将连续 PUSH 消息合并为一帧 `{"type":"PUSH","data":{"messages":[...]}}`。
- 已发送消息写入连接级 `pending` map；客户端回 `ACK {ids}` 后移除并标记 DELIVERED。
- 超过 `ack-timeout-ms` 未 ACK：重新入队（`attempts+1`），最多重试 `ack-max-retries` 次，之后丢弃并打点 `im_ws_ack_dropped_total`；离线消息仍可通过同步接口找回。
- 应用层 PING/PONG + 90s 空闲断开；仅 flush 线程写 session，避免并发写 WS。

## 6. 已读回执

- 客户端上报 `{conversationId, lastReadSeq}`。
- 服务端校验成员身份，水位取 `min(lastReadSeq, conversation.latestSeq)`，只允许前进。
- Redis `read:{cid}:{uid}` 即时更新；Kafka `im.read` 异步持久化；失败时直接 upsert MySQL 兜底。
- 消费端再次校验 `0 ≤ seq ≤ latestSeq`，非法事件进死信表。
- 私聊：向对方在线连接推 `RECEIPT`；群聊：只更新水位，不广播逐人回执。

## 7. 文件传输

1. `POST /api/files/init`：登记文件元数据（大小、SHA256、类型、uploadId）；同用户同 SHA256 的 ACTIVE 文件直接**秒传**返回 fileId + 下载 URL。
2. `GET /api/files/upload/{uploadId}/parts`：列举 MinIO `uploads/{uploadId}/part-*` 得到已传分片，为缺失分片生成预签名 PUT URL（断点续传）。
3. 客户端直传 MinIO，不经过应用。
4. `POST .../complete`：校验分片齐全，`composeObject` 合成 `files/{yyyyMM}/{fileId}`，校验最终大小，标记 ACTIVE，清理分片。
5. 发送 `IMAGE/FILE` 消息时校验文件属于发送者且 ACTIVE；消息落库时回填 `im_file.message_id`。
6. 清理：
   - MinIO/S3 lifecycle：应用启动时通过 SDK 写入 `uploads/` 前缀 1 天过期规则（后端不支持时告警跳过），兜底孤儿分片。
   - `FileCleanupJob`：ACTIVE 但 6 小时未关联消息的孤儿对象删除；超过 24h 未完成的 upload 标记 CLEANED。

## 8. 数据模型

| 表 | 关键字段 / 索引 | 作用 |
|---|---|---|
| `im_user` | `username` 唯一 | 用户 |
| `im_conversation` | `biz_key` 唯一（私聊 `s:min:max`）、`last_seq` | 会话 |
| `im_conversation_member` | `(conversation_id, user_id)` 唯一 | 成员 |
| `im_message` | PK 雪花 id；`(conversation_id, seq)` 唯一；`(sender_id, client_msg_id)` 唯一 | 消息 |
| `im_message_inbox` | `request_hash` 唯一 | 消费去重 |
| `im_read_receipt` | PK `(conversation_id, user_id)` | 已读水位 |
| `im_file` | `upload_id` 唯一；`(uploader_id, sha256, status)`；`(status, message_id, created_at)` | 文件元数据/回收 |
| `im_dead_letter` | `created_at` | 死信归档（消费失败 / 非法回执） |

## 9. Redis / Kafka 清单

Redis：

| Key | 类型 | 说明 |
|---|---|---|
| `conv:{id}:seq` | string | 会话序号计数器 |
| `conv:{id}:last_seq` | string | 最新已发布序号 |
| `conv:{id}:msgs` | zset | 最近 1000 条消息 JSON，score=seq，TTL 1h |
| `conv:{id}:members` | set | 成员缓存，TTL 30min |
| `stats:conv:{id}:msgs:{bucket}` | string | 10s 消息计数，TTL 120s |
| `read:{cid}:{uid}` | string | 已读水位，TTL 7d |
| `status:conv:{id}` | hash | messageId → status |
| `status:dirty` | set | 待回填的会话 |
| `dedup:ack:{uid}:{clientMsgId}` | string | 发送幂等 ACK，TTL 1h |

Kafka：

| Topic | Key | 说明 |
|---|---|---|
| `im.message` | conversationId | 消息事件，3 分区 |
| `im.read` | conversationId | 已读水位事件 |
| `im.message.status` | conversationId | 投递状态批量事件 |
| `*-dlt` | 原 key | 消费重试耗尽后的死信 topic，由 `DltConsumer` 落库 |

## 10. 故障处理矩阵

| 故障 | 行为 |
|---|---|
| Kafka 生产失败 | 发送方收到 503 / WS ERROR，不返回 SEND_ACK；客户端可重试（dedup 保证幂等） |
| 消费批量失败 | 整组降级逐条事务；失败行写死信；死信写失败则触发 Kafka 重试/DLT |
| 消费重复 | Inbox 唯一索引过滤，不重复推送 |
| WS 未 ACK | 超时重推，达到上限丢弃；客户端重连 sync 补齐 |
| 缓存 miss | 回源 MySQL 并回填 ZSET |
| Redis 重启 | 序号 Lua 保护 + MAX(seq) 初始化 + 启动预热；AOF |
| 已读事件非法/越界 | 死信表归档，不推进水位 |
| MinIO 分片残留 | lifecycle 1 天过期 + complete 后主动删除 |
| 孤儿文件 | 定时任务按消息引用检查并清理 |

## 11. 扩展路径

- **多实例 WS**：连接注册表替换为「网关 + 节点路由」；会话成员在线的节点通过 Redis pub/sub 转发推送，批量与 ACK 逻辑不变。
- **seq 热点**：单会话超高 QPS 时可按会话 hash 分片或改用分段号段（客户端仍按键排序）。
- **存储分片**：`im_message` 按 `conversation_id` 分库分表；缓存 ZSET 可按会话天然分片。
- **群已读人数**：单独维护每会话已读计数 ZSET，按需聚合，不做逐人广播。
