# REST API

统一响应：

```json
{"code":0,"message":"ok","data":{}}
```

- 失败时 HTTP 状态码与 `code` 一致（400/401/403/404/409/5xx）。
- 鉴权：`Authorization: Bearer <JWT>`；`/api/auth/**` 与静态资源除外。
- 所有 ID 在 JSON 中以字符串返回。

## 鉴权

### POST /api/auth/register

```json
{"username":"alice_1","password":"123456","nickname":"Alice"}
```

### POST /api/auth/login

```json
{"username":"alice","password":"123456"}
```

响应：

```json
{
  "code": 0,
  "data": {
    "userId": "1",
    "username": "alice",
    "nickname": "Alice",
    "token": "eyJhbGciOi..."
  }
}
```

## 会话

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/conversations/single` | `{peerId}` 创建/获取私聊 |
| POST | `/api/conversations/group` | `{name, memberIds}` 创建群聊 |
| GET | `/api/conversations` | 会话列表（lastMessage / unread / peer 信息） |
| GET | `/api/conversations/{id}/members` | 成员列表 |

## 消息

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/conversations/{id}/messages` | 发送消息，同步等待 Kafka ack |
| GET | `/api/conversations/{id}/messages?afterSeq=0&limit=50` | 按 seq 增量拉取 |
| POST | `/api/conversations/{id}/read` | `{lastReadSeq}` 推进已读水位 |
| POST | `/api/sync` | 重连批量同步 |

发送请求：

```json
{
  "clientMsgId": "c-1001",
  "type": "TEXT",
  "content": "hello",
  "fileId": null,
  "extra": {"mentions": ["2"]}
}
```

响应：

```json
{
  "code": 0,
  "data": {
    "clientMsgId": "c-1001",
    "messageId": "1890000000000000001",
    "seq": 42,
    "conversationId": "3",
    "timestamp": 1734000000000
  }
}
```

同步请求：

```json
{
  "cursors": [
    {"conversationId": "3", "lastSeq": 42},
    {"conversationId": "5", "lastSeq": 0}
  ]
}
```

## 文件

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/files/init` | 初始化上传；同 SHA256 秒传 |
| GET | `/api/files/upload/{uploadId}/parts` | 已传分片 + 缺失分片预签名 PUT URL |
| POST | `/api/files/upload/{uploadId}/complete` | 合并分片、校验大小、返回下载 URL |
| POST | `/api/files/upload/{uploadId}/abort` | 取消上传并清理分片 |
| GET | `/api/files/{fileId}/url` | 获取预签名下载 URL（校验会话访问权限） |

### 分片上传流程

1. 初始化：

```json
POST /api/files/init
{
  "fileName": "demo.pdf",
  "size": 12582912,
  "sha256": "9f2c...（64 hex）",
  "contentType": "application/pdf"
}
```

```json
{
  "fileId": "10",
  "uploadId": "0b9f...",
  "chunkSize": 5242880,
  "totalParts": 3,
  "instant": false,
  "downloadUrl": null
}
```

2. 查询缺失分片：

```json
GET /api/files/upload/{uploadId}/parts
```

```json
{
  "chunkSize": 5242880,
  "totalParts": 3,
  "uploadedParts": [1],
  "parts": [
    {"partNumber": 2, "url": "http://localhost:9000/linkchat/uploads/...&X-Amz-Signature=..."},
    {"partNumber": 3, "url": "..."}
  ]
}
```

3. 客户端对每个缺失分片 `PUT` 到对应 URL（直接写 MinIO，不经过应用），然后：

```json
POST /api/files/upload/{uploadId}/complete
```

4. 发送附件消息：

```json
POST /api/conversations/3/messages
{"clientMsgId":"c-file-1","type":"FILE","fileId":"10","content":"demo.pdf"}
```

清理策略：`complete` 后删除分片；未完成分片由 MinIO lifecycle 1 天过期；孤儿文件由 `FileCleanupJob` 回收。

## 错误示例

```json
HTTP 403
{"code":403,"message":"not a member of this conversation","data":null}
```

```json
HTTP 503
{"code":503,"message":"message publish failed, please retry","data":null}
```
