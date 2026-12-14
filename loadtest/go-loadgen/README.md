# Go load generator

```bash
cd loadtest/go-loadgen
go mod tidy
go run . -base http://localhost:8080 -users 100 -duration 60s -interval 1000ms
```

统计口径：

- `sent`：客户端发出的 SEND 帧数；
- `acked`：收到 SEND_ACK 的条数（Kafka broker 已确认）；
- `ack_rate`：`acked/sent`，低于 99% 时进程以退出码 2 结束；
- `ack latency`：SEND → SEND_ACK 的 P50/P95/P99；
- `push_messages`：收到的完整 PUSH 消息数；
- `notifies`：高负载房间收到的 NOTIFY 次数；
- `pull_failures`：NOTIFY 后增量拉取失败次数。

压测器会自行注册用户、建群；运行结束后不会自动清理数据。
