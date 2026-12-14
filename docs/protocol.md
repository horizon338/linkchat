# WebSocket 协议

## 连接

```
ws://localhost:8080/ws?token=<JWT>
```

- 握手阶段校验 JWT，失败返回 HTTP 401。
- 连接成功后服务端立即发送 `HELLO`。
- 所有帧为 JSON 文本；ID 字段（userId / conversationId / messageId / fileId）使用字符串，避免 JS 精度丢失。

## 客户端 → 服务端

| type | data | 说明 |
|---|---|---|
| `PING` | — | 心跳，服务端返回 `PONG` |
| `SEND` | `{clientMsgId?, conversationId, type?, content?, fileId?, extra?}` | 发送消息；`clientMsgId` 缺省由服务端生成。ACK 在 Kafka 持久化后返回 |
| `ACK` | `{ids: ["messageId", ...]}` | 确认收到 PUSH 消息（批量） |
| `READ` | `{conversationId, lastReadSeq}` | 推进已读水位 |

`SEND` 的 `type`：`TEXT` / `IMAGE` / `FILE` / `SYSTEM`。`IMAGE`、`FILE` 必须携带 `fileId`。

## 服务端 → 客户端

| type | data | 说明 |
|---|---|---|
| `HELLO` | `{userId, serverTime}` | 连接建立 |
| `PONG` | `{serverTime}` | 心跳响应 |
| `SEND_ACK` | `{clientMsgId, messageId, conversationId, seq, timestamp}` | 消息已写入 Kafka（不等待入库） |
| `PUSH` | `{messages: [Message]}` | 完整消息推送，可能一次多条（连接级批量） |
| `NOTIFY` | `{conversationId, latestSeq}` | 高负载房间只发序号通知，客户端按 `afterSeq` 拉取 |
| `RECEIPT` | `{conversationId, userId, lastReadSeq}` | 私聊对方已读水位 |
| `ERROR` | `{code, message, clientMsgId?}` | 发送/读回执失败等 |

`Message` 结构（ID 均为字符串）：

```json
{
  "id": "1890000000000000001",
  "conversationId": "3",
  "seq": 42,
  "senderId": "2",
  "clientMsgId": "c-42",
  "type": "TEXT",
  "content": "hello",
  "fileId": null,
  "extra": null,
  "createdAt": 1734000000000,
  "status": "SENT"
}
```

## 典型流程

### 发送（低负载房间）

```text
C -> S  {"type":"SEND","data":{"conversationId":"3","clientMsgId":"c-1","content":"hi"}}
S -> C  {"type":"SEND_ACK","data":{"clientMsgId":"c-1","messageId":"...","conversationId":"3","seq":42,"timestamp":...}}
S -> B  {"type":"PUSH","data":{"messages":[{...seq:42...}]}}
B -> S  {"type":"ACK","data":{"ids":["..."]}}     // 服务端标记 DELIVERED 并移出 pending
```

### 高负载房间（推拉协同）

```text
S -> C  {"type":"NOTIFY","data":{"conversationId":"3","latestSeq":108}}
C -> S  {"type":"READ","data":{"conversationId":"3","lastReadSeq":108}}
C <=REST GET /api/conversations/3/messages?afterSeq=100&limit=200
```

客户端按本地序号增量拉取；缓存命中直接返回，未命中回源 MySQL。

### 未 ACK 重推

- 服务端为该连接保存 pending（messageId → 内容、发送时间、重试次数）。
- 超过 `linkchat.ws.ack-timeout-ms`（默认 5s）未收到 ACK：重新入队。
- 最多重试 `linkchat.ws.ack-max-retries`（默认 3）次，之后丢弃并计入 `im_ws_ack_dropped_total`。
- 客户端应按 `message.id` 去重。

### 断线重连

1. 重新建连后调用 `POST /api/sync`，携带每个会话的本地游标：

```json
{"cursors":[{"conversationId":"3","lastSeq":108},{"conversationId":"5","lastSeq":0}]}
```

2. 返回每个会话的增量消息、`latestSeq`、`readSeq`、`unread`。

## 心跳与关闭

- 客户端建议每 25s 发送 `PING`。
- 服务端 90s 未收到任何帧会关闭连接（`linkchat.ws.heartbeat-timeout-seconds`）。
- 关闭码：正常关闭 `1000`；握手鉴权失败 HTTP 401。
