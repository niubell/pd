# 使用 S3 后端运行 TSO 微服务

TSO 微服务支持通过配置项在 **etcd** 与 **S3** 之间选择选主与时间戳落盘的后端；服务注册与发现仍使用 etcd。本文说明如何启动 pd-server 并以本地 S3（如 MinIO）进行测试。

## 前提

- 已构建：`make` 或 `make pd-server`
- 需要 **etcd**：用于 TSO 服务注册、keyspace group 元数据等（不能省）
- 需要 **S3 兼容存储**：用于 TSO 选主与时间戳落盘（仅当 `tso-storage.backend = "s3"` 时）

## 一、仅运行 TSO 微服务（S3 后端）

适用于：只跑 TSO、选主与时间戳用 S3，服务发现用已有 etcd。

### 1. 启动 etcd

若尚未有 etcd，可先单独起一个（例如 2379 端口），或先启动 PD 主服务以使用其内嵌 etcd（见下一节）。

### 2. 启动本地 S3（MinIO）

**安装 MinIO**（示例）：

```bash
# macOS
brew install minio/stable/minio
# 或从 https://min.io/download 下载
```

**启动 MinIO**（默认 API 端口 9000）：

```bash
mkdir -p /tmp/minio-data
minio server /tmp/minio-data
```

如需与示例配置中的端口一致，可指定 8333：

```bash
minio server /tmp/minio-data --address ":8333"
```

**创建 bucket**（与配置中的 `bucket` 一致）：

- 打开 http://localhost:9000（或 http://localhost:8333）
- 登录（默认 access-key: `minioadmin`, secret-key: `minioadmin`）
- 创建 bucket，例如：`pd-tso`

### 3. 配置 TSO 使用 S3

编辑 `conf/tso-config.toml`（或你的 TSO 配置文件）：

- `backend-endpoints`：指向 etcd（例如 `http://127.0.0.1:2379`）
- `[tso-storage]`：`backend = "s3"`
- `[tso-storage.s3]`：region、bucket、endpoint、access-key、secret-access-key 等

**若 MinIO 在默认 9000 端口**，示例：

```toml
[tso-storage]
backend = "s3"

[tso-storage.s3]
region = "us-east-1"
bucket = "pd-tso"
prefix = "pd/tso/cluster-1"
endpoint = "http://localhost:9000"
force-path-style = true
access-key = "minioadmin"
secret-access-key = "minioadmin"
```

**若 MinIO 在 8333 端口**（与仓库中示例一致），可保持：

```toml
endpoint = "http://localhost:8333"
# force-path-style 按需，MinIO 有时需要 true
access-key = "admin"
secret-access-key = "key"
```

### 4. 启动 TSO 微服务

```bash
./bin/pd-server services tso --config conf/tso-config.toml
```

若配置文件不在项目根目录：

```bash
./bin/pd-server services tso --config /path/to/your/tso-config.toml
```

命令行可覆盖部分配置，例如：

```bash
./bin/pd-server services tso --config conf/tso-config.toml \
  --backend-endpoints "http://127.0.0.1:2379" \
  --listen-addr "http://0.0.0.0:3379"
```

---

## 二、PD 主服务 + TSO 微服务（S3 后端）

需要完整 PD 集群（API + 调度等）且 TSO 使用 S3 时：先起 PD（带 etcd），再起 TSO 微服务并指向同一 etcd。

### 1. 启动 PD 主服务（含 etcd）

使用 PD 主配置（例如 `conf/config.toml`），保证 etcd 监听 2379：

```bash
./bin/pd-server --config conf/config.toml
```

若使用默认配置，需确保 `client-urls` 等包含 `http://127.0.0.1:2379`。

### 2. 启动本地 S3 与配置 TSO

同上一节：启动 MinIO、创建 bucket、配置 `conf/tso-config.toml` 中 `[tso-storage]` 为 S3，并设置：

```toml
backend-endpoints = "http://127.0.0.1:2379"
```

### 3. 启动 TSO 微服务

```bash
./bin/pd-server services tso --config conf/tso-config.toml
```

这样 PD 主服务负责 etcd、API 与调度；TSO 独立进程用 S3 做选主与时间戳落盘，并在同一 etcd 上注册，供其他组件发现。

---

## 三、配置项说明（S3）

| 配置项 | 说明 |
|--------|------|
| `[tso-storage] backend` | `"etcd"`（默认）或 `"s3"` |
| `[tso-storage.s3] region` | 必填，如 `us-east-1` |
| `[tso-storage.s3] bucket` | 必填，对象存储 bucket 名 |
| `[tso-storage.s3] prefix` | 可选，对象键前缀；不填则用 `pd/tso/cluster-<clusterID>`（需 clusterID 已初始化） |
| `[tso-storage.s3] endpoint` | 可选，S3 兼容端点，如 `http://localhost:9000`（MinIO） |
| `[tso-storage.s3] force-path-style` | 可选，MinIO 常设为 `true` |
| `[tso-storage.s3] access-key` / `secret-access-key` | 可选，与 AWS 默认链二选一；若使用则需同时提供 |

---

## 四、常见问题

- **连接被拒绝 / 超时**：确认 MinIO 已启动，且 `endpoint` 的地址和端口正确；防火墙/安全组放行。
- **403 / Access Denied**：检查 bucket 是否已创建、access-key/secret-key 是否正确；MinIO 控制台可创建 Access Key。
- **PreconditionFailed / 条件写失败**：多为并发或 ETag 冲突，一般重试即可；若持续出现需检查存储是否支持条件写（If-Match/If-None-Match）。
- **默认后端**：未配置或 `backend` 为空时，使用 **etcd**。

---

## 五、小结

- **仅测 TSO + S3**：  
  1）起 etcd；2）起 MinIO 并建 bucket；3）配置 `conf/tso-config.toml` 的 `backend = "s3"` 与 S3 参数；4）执行  
  `./bin/pd-server services tso --config conf/tso-config.toml`

- **PD 全集群 + TSO 用 S3**：  
  1）`./bin/pd-server --config conf/config.toml`；2）起 MinIO、配置 TSO 的 S3；3）  
  `./bin/pd-server services tso --config conf/tso-config.toml`（其中 `backend-endpoints` 指向 PD 的 etcd）。

服务注册与发现始终通过 etcd 的 `backend-endpoints`；S3 仅用于 TSO 的选主与时间戳持久化。
