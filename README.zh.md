# mesync

轻量级、文件系统原生的跨机器消息同步守护进程。

无需 Redis，无需 RabbitMQ，只需文件与 HTTP。单一静态二进制文件。

## 架构设计

同一台机器可以同时承担两种角色 —— Hub 服务端与客户端守护进程可在同一台机器上独立运行：

```
                        ┌──────────────────────────────────┐
                        │             机器 1                │
                        │                                   │
                        │   ┌─────────────┐ ┌───────────┐  │
                        │   │  Hub 服务端  │ │  守护进程  │  │
                        │   │ (mesync     │◄►│ (mesync   │  │
                        │   │  serve)     │ │  start)   │  │
                        │   └──────┬──────┘ └───────────┘  │
                        └──────────┼───────────────────────┘
                                   │
                   ┌───────────────┼───────────────┐
                   ▼                               ▼
        ┌──────────────────┐           ┌──────────────────┐
        │      机器 2       │           │      机器 3       │
        │  (mesync start)  │           │  (mesync start)  │
        └──────────────────┘           └──────────────────┘
```

**工作方式：**
- 机器 1 同时运行 `mesync serve`（Hub）和 `mesync start`（客户端）
- 机器 1 的客户端将 `MESYNC_SERVER_URL` 指向 `http://localhost:8080`，连接本地 Hub
- 机器 2 和机器 3 将 URL 指向机器 1 的 IP，以相同方式同步
- 广播消息会发送给所有已注册的机器，发送方自身除外
- 定向消息（`--target machine-2`）只送达指定目标

## 守护进程工作流程

每个客户端机器每 5 秒轮询一次：

1. **发件箱扫描** — 将 `~/.daemon/outbox/` 中的 JSON 文件发送至 Hub，成功后归档到 `sent/`，失败则移入 `failed/`
2. **收件箱拉取** — 从服务器拉取新消息，写入 `~/.daemon/inbox/`，并执行对应的 Hook 脚本（如存在）
3. **自动清理** — 定期删除 `sent/` 中的过期文件

```
~/.daemon/
├── config.toml   # 可选配置文件
├── outbox/       # 本机 → 服务器（待发送）
├── inbox/        # 服务器 → 本机（已接收）
├── sent/         # 已成功发送的归档
├── failed/       # 发送失败（可手动重试）
└── hooks/        # 收到消息时触发的可执行脚本
```

## 安装

```bash
cargo build --release
# 二进制文件位于 ./target/release/mesync
sudo cp target/release/mesync /usr/local/bin/
```

## 快速开始

**在 Hub 机器（机器 1）上：**

```bash
# 在后台启动 Hub 服务端
mesync serve &

# 启动守护进程（连接本地 Hub）
export MESYNC_SERVER_URL=http://localhost:8080
mesync start
```

**在其他客户端机器（机器 2、3 ...）上：**

```bash
export MESYNC_SERVER_URL=http://machine1:8080
mesync start
```

**从任意脚本发送消息：**

```bash
mesync send task.event --payload '{"job": "build", "repo": "myapp"}'
mesync send notify.alert --priority high --target machine-2 --payload '{"msg": "磁盘已满"}'
```

**查看消息队列：**

```bash
mesync list outbox
mesync list inbox
mesync list failed
mesync retry          # 将失败的消息重新放入发件箱
mesync flush sent     # 清空已发送归档
```

## 配置

配置优先级（从高到低）：

1. 环境变量
2. `~/.daemon/config.toml`
3. 内置默认值

### config.toml

将配置文件放置于 `~/.daemon/config.toml`（或 `$MESYNC_BASE_DIR/config.toml`）：

```toml
# Hub 服务器地址
server_url = "http://hub.internal:8080"

# 覆盖用于消息路由的主机名
# host_id = "my-machine"

# 守护进程轮询间隔，单位：秒（默认：5）
poll_interval = 10

# sent/ 目录中文件的保留时长，单位：秒（默认：86400 = 24小时）
sent_ttl = 3600

# HTTP 请求超时时间，适用于发送/拉取/确认操作，单位：秒（默认：10）
http_timeout = 15
```

### 环境变量

| 变量名 | 默认值 | 说明 |
|--------|--------|------|
| `MESYNC_SERVER_URL` | `http://localhost:8080` | Hub 服务器地址 |
| `MESYNC_HOST_ID` | 系统主机名 | 消息路由中的本机标识 |
| `MESYNC_BASE_DIR` | `~/.daemon` | 队列与配置文件的根目录 |
| `MESYNC_POLL_INTERVAL` | `5` | 守护进程轮询间隔（秒） |
| `MESYNC_SENT_TTL` | `86400` | sent/ 文件过期时间（秒） |
| `MESYNC_HTTP_TIMEOUT` | `10` | HTTP 请求超时时间（秒） |

## 消息格式

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "type": "task.event",
  "source": "hostname",
  "target": null,
  "priority": "normal",
  "created_at": "2024-01-15T10:30:00.123456+00:00",
  "payload": {}
}
```

| 字段 | 取值 | 说明 |
|------|------|------|
| `priority` | `high` / `normal` / `low` | 决定同一轮询周期内的发送顺序 |
| `target` | 主机名或 `null` | `null` 表示广播给所有已注册的机器 |

## Hook 脚本

在 `~/.daemon/hooks/<消息类型>` 放置一个可执行文件，收到对应消息时会自动触发，完整的消息 JSON 通过标准输入传入：

```bash
#!/bin/bash
# ~/.daemon/hooks/task.event
msg=$(cat)
echo "$msg" | jq .payload | my-worker
```

## 设计说明

- **原子写入** — 消息通过 `rename(2)` 写入，不会出现写一半的残缺文件
- **幂等投递** — 每条消息有唯一 UUID，收件箱在确认前会去重，防止重复处理
- **有序投递** — 文件命名为 `YYYYMMDDTHHmmss_<uuid>.json`，天然按创建时间排序
- **单一二进制** — `cargo build --release` 生成一个独立的可执行文件，无需运行时依赖
