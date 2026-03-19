# tso-server-rs Design

## 1. 背景与目标

`tso-server-rs` 是 PD TSO 微服务的 Rust 实现，目标是在不改变外部行为的前提下替换现有 Go 版 TSO 微服务。

核心目标：

- 对外协议兼容：保持 gRPC、HTTP、etcd 元信息格式与 Go 版一致。
- 存储兼容：继续使用 etcd 选主、注册服务、存储 keyspace group 元信息和持久化时间戳。
- 行为兼容：默认 keyspace group、split/merge、主切换、最小时间戳等语义与 Go 版对齐。
- 高性能：TSO 生成热路径尽量只做内存操作，避免不必要的分配、序列化和远程 I/O。
- 简单实现：模块职责单一，避免引入额外抽象层。

非目标：

- 不重写 PD 的 keyspace group 管理逻辑；split/merge 的最终状态收敛仍通过 PD HTTP 回调完成。
- 不提供 pprof。
- 不在 release build 中暴露测试调试接口。

## 2. 设计约束

实现必须满足以下不变量：

1. 同一个 keyspace group 在任意时刻至多只有一个 primary 负责发号。
2. 同一个 keyspace group 返回的 TSO 必须严格递增。
3. 不同 keyspace group 之间的路由必须由 keyspace group catalog 决定，不能本地猜测。
4. etcd 中已有 key/value 的路径、值格式、默认值语义不能破坏兼容性。
5. primary 失效、租约失效、watch 中断后必须可自动恢复。

## 3. 整体架构

`tso-server-rs` 是单进程、多 keyspace-group 的服务。进程级状态由 `AppState` 管理，每个本地承载的 keyspace group 对应一个 `ManagedGroup`。

```text
+-------------------------------+
|         tso-server-rs         |
|                               |
|  +-------------------------+  |
|  |        AppState         |  |
|  |-------------------------|  |
|  | config / cluster_id     |  |
|  | routing catalog         |  |
|  | tso node catalog        |  |
|  | local group handles     |  |
|  | deleted group set       |  |
|  | metrics / HTTP client   |  |
|  +-------------------------+  |
|         |           |         |
|         |           +-----------------------------+
|         |                                         |
|  +------+-------------------+                     |
|  |   ManagedGroup(group=0)  | ...                 |
|  |--------------------------|                     |
|  | election loop            |                     |
|  | allocator loop           |                     |
|  | OracleState              |                     |
|  | leadership cache         |                     |
|  +--------------------------+                     |
|                                                   |
|  shared listener: HTTP + gRPC on one port         |
+-------------------------------+-------------------+
                                |
             +------------------+------------------+
             |                                     |
         +---v---+                             +---v---+
         | etcd  |                             |  PD   |
         +-------+                             +-------+
```

进程内后台任务分两类：

- 进程级循环：
  - keyspace group catalog watch
  - tso service registry watch
  - primary priority rebalance
  - merge reconciliation
  - split patrol
  - deleted group cleaner
  - service registry lease keepalive
- group 级循环：
  - election loop
  - allocator loop
  - primary / expected-primary lease keepalive

## 4. 模块划分

### 4.1 `config.rs`

负责配置加载、CLI/TOML 合并、默认值和合法性校验。

关键点：

- 配置文件格式与 Go 版保持一致。
- CLI 参数可以覆盖 TOML 文件中的对应字段。
- `enable_test_endpoints`、`test_fast_timers` 是测试专用开关，只允许在 `debug_assertions` 打开时使用。

### 4.2 `logging.rs`

负责 tracing 初始化和动态日志级别切换。

### 4.3 `path.rs`

负责所有 etcd 路径拼接，必须与 Go 版完全兼容。

### 4.4 `codec.rs`

负责 etcd value 和 HTTP payload 的编码/解码兼容：

- 时间戳：8 字节大端序，兼容 Go 的 `Uint64ToBytes/BytesToUint64`
- 服务注册信息：JSON
- keyspace group 元信息：JSON
- primary participant：protobuf

### 4.5 `oracle.rs`

负责单个 allocator 的内存时间戳窗口管理：

- `sync_timestamp`
- `update_timestamp`
- `generate`
- `reset`
- `compose_tso` / `parse_tso`

### 4.6 `server.rs`

系统核心，包含：

- 进程级状态 `AppState`
- group 级状态 `ManagedGroup`
- group 路由 catalog
- tso 节点 catalog
- etcd 存储适配
- gRPC / HTTP handler
- split / merge 状态收敛

### 4.7 `main.rs`

负责配置加载、日志初始化、启动服务。

## 5. 兼容性边界

### 5.1 etcd 路径兼容

主要路径如下：

| 用途 | etcd 路径 |
| --- | --- |
| cluster id | `/pd/cluster_id` |
| 默认 group primary | `/ms/{cluster_id}/tso/00000/primary` |
| 默认 group expected-primary | `/ms/{cluster_id}/tso/00000/primary/expected_primary` |
| 非默认 group primary | `/ms/{cluster_id}/tso/keyspace_groups/election/{group_id:05}/primary` |
| 非默认 group expected-primary | `/ms/{cluster_id}/tso/keyspace_groups/election/{group_id:05}/primary/expected_primary` |
| 默认 group 持久化 timestamp | `/pd/{cluster_id}/timestamp` |
| 非默认 group 持久化 timestamp | `/ms/{cluster_id}/tso/{group_id:05}/gta/timestamp` |
| keyspace group membership | `/pd/{cluster_id}/tso/keyspace_groups/membership/{group_id:05}` |
| tso service registry | `/ms/{cluster_id}/tso/registry/{service_addr}` |

### 5.2 etcd value 兼容

| 用途 | 格式 | 说明 |
| --- | --- | --- |
| cluster id | 8 字节大端序 `u64` | 与 Go 版一致 |
| persisted timestamp | 8 字节大端序 `u64 ns` | 与 Go 版一致 |
| service registry entry | JSON | 字段名与 Go 一致 |
| keyspace group membership | JSON | 字段名与 Go 一致 |
| primary value | protobuf `Participant` | 与 Go 的 participant 编码一致 |
| expected-primary value | UTF-8 地址字符串 | 保存目标 primary 地址 |

### 5.3 默认 group 语义兼容

`RoutingCatalog::from_snapshot` 会对 group 0 做规范化：

- 如果 etcd 中没有默认 group，则本地合成一个默认 group。
- 默认 group 必须包含 keyspace `0`。
- 默认 group 在成员为空时自动回填本地地址。
- 默认 group 的 `user_kind` 为空时填充 `basic`。

这样可以兼容 Go 版已有集群中的历史数据和默认行为。

## 6. 启动与关闭流程

### 6.1 启动流程

1. 加载配置并校验。
2. 连接 etcd。
3. 从 `/pd/cluster_id` 读取 cluster id。
4. 拉取 keyspace group snapshot，构建 `RoutingCatalog`。
5. 拉取 tso service registry snapshot，构建 `TsoNodeCatalog`。
6. 在 service registry 下注册当前节点，并绑定 etcd lease。
7. 为当前节点负责的 keyspace group 创建 `ManagedGroup` 并启动其后台循环。
8. 启动进程级后台循环。
9. 在一个 TCP 监听端口上同时提供 HTTP 和 gRPC 服务。

### 6.2 关闭流程

1. 进程级 shutdown 广播置位。
2. 关闭所有本地 `ManagedGroup`。
3. 主动撤销 service registry lease。
4. `ManagedGroup` 在关闭时主动 resign primary。

## 7. 路由与本地 group 生命周期

### 7.1 RoutingCatalog

`RoutingCatalog` 保存当前 revision 下的 keyspace group 视图：

- `groups`: `group_id -> KeyspaceGroup`
- `keyspace_lookup`: `keyspace_id -> group_id`
- `mod_revision`: etcd revision

请求路由顺序：

1. 先校验 `requested_group_id` 是否合法。
2. 如果请求显式指定的 group 存在且包含该 keyspace，则直接使用。
3. 否则回退到 `keyspace_lookup`。
4. 如果仍找不到且请求的是默认 group，则回退到默认 group。
5. 否则报 `keyspace not assigned`。

### 7.2 本地 group 创建与销毁

`AppState::apply_group_snapshot` 按 snapshot 收敛本地 `ManagedGroup` 集合：

- 只为“分配给本机”的 group 创建本地句柄。
- 判断“是否分配给本机”时会忽略 `http/https` scheme 差异。
- 旧 snapshot 中存在、新 snapshot 中消失的 group 会被标记到 `deleted_groups`，后续异步清理其持久化 timestamp。

## 8. primary 选举与切换

### 8.1 两把租约键

每个 keyspace group 使用两把键：

- `primary`
- `expected-primary`

设计意图：

- `primary` 表示当前 etcd 视角下的主。
- `expected-primary` 表示当前“应当继续提供服务的主”。

只有同时满足以下条件，group 才进入 `serving = true`：

- 成功抢到 `primary`
- 成功写入 `expected-primary`
- 本地初始化完成

这样可以把“成为主”和“继续服务”拆开，方便主切换与故障恢复。

### 8.2 抢主过程

`ManagedGroup::campaign_primary` 的流程：

1. 如果 `expected-primary` 已存在且不是自己，放弃抢主。
2. 如果 split target 还没满足 `campaign_ready` 条件，放弃抢主。
3. 申请 primary lease。
4. 通过 etcd txn 以 `create_revision(primary) == 0` 条件写入 `primary`。
5. 成功后初始化内存时间戳窗口。
6. 申请 expected-primary lease，并写入自己的地址。
7. 将 `serving` 置为 `true`，启动两条 lease keepalive。

### 8.3 观测与失效处理

`observe_primary` 会把当前状态分成五类：

- `Missing`
- `Other`
- `ServingSelf`
- `ServingSelfWithoutExpected`
- `StaleSelf`

典型处理：

- 主缺失时尝试 campaign。
- 别人是主时 watch primary 变化。
- 自己是主且 still serving 时 watch expected-primary 变化。
- 自己在 etcd 里还是主，但本地不再 serving 时主动删掉 stale primary。
- 任一 lease keepalive 异常时执行 `resign_primary`。

### 8.4 主切换

默认 group 支持 `/tso/api/v1/primary/transfer` 主切换。

实现方式不是直接改写 `primary`，而是：

1. 当前主撤销旧的 expected-primary lease。
2. 写入新的 `expected-primary = target_addr`。
3. 当前主的 `wait_for_primary_term_end` 观察到 expected-primary 变化后主动 `resign_primary`。
4. 目标节点在后续 election loop 中抢到 `primary`。

这样可以避免粗暴覆盖 `primary` 导致双主。

### 8.5 优先级重平衡

`primary_priority_check_loop` 周期性检查：

- 当前 group 是否由本机 serving
- group 是否处于普通状态，不在 split/merge 中
- 是否存在更高优先级且存活的成员

若存在，则触发主切换。

## 9. TSO 分配算法

### 9.1 时间戳格式

TSO 与 Go 版兼容：

- 高位：physical milliseconds
- 低 18 位：logical counter

即：

```text
tso = (physical_ms << 18) | logical
```

### 9.2 OracleState

每个 `ManagedGroup` 内部维护一个 `OracleState`：

- `physical_ms`
- `logical`
- `last_saved_ms`
- `initialized`

### 9.3 初始化

`initialize()` 会：

1. 从 etcd 读取持久化 timestamp
2. 用当前时间和持久化值计算新的窗口起点
3. 立即把新的保存上界写回 etcd

首次收到请求时，`generate_tso_for_request` 会强制做一次 resync，避免新主沿用旧内存状态。

### 9.4 热路径

稳定发号路径为：

1. 检查当前 group 是否 still serving
2. 在内存中执行 `oracle.generate(count)`
3. 更新 metrics
4. 返回 `Timestamp`

热路径特点：

- 不访问 etcd
- 不做 JSON/protobuf 编码
- 仅依赖一个 `parking_lot::Mutex<OracleState>`
- 周期性持久化由 allocator loop 异步推进

### 9.5 周期推进

`allocator_loop` 按 `tso_update_physical_interval` 周期运行：

- 如果物理时间推进超过 1ms，更新物理时间
- 如果 logical 使用量超过一半，主动推进到下一毫秒
- 如果窗口接近 `last_saved_ms`，先把新保存上界落到 etcd

若更新时间戳窗口失败，会记录告警并主动 resign primary。

### 9.6 Reset TSO

支持 reset：

- 校验不能倒退，除非 `ignore_smaller = true`
- 校验不能超出 `max_reset_ts_gap`，除非 `skip_upper_bound_check = true`
- 若新的物理时间逼近持久化上界，则先持久化新窗口

## 10. Split / Merge 状态机

### 10.1 设计原则

Rust 侧不负责生成 split/merge 元信息，只负责：

- 识别 PD 已写入的 split/merge 状态
- 驱动本地时间戳收敛
- 在条件满足后通过 PD HTTP API 回调“结束该状态”

这样可以最大限度复用现有 PD 语义。

### 10.2 Split target

当请求被路由到 split target group 时：

1. `route_tso_request` 先调用 `reconcile_split_target`
2. 读取 split source 和 split target 的最小时间戳
3. 如果 source 更领先，则 reset target 到 `source.physical + 1`
4. 调用 PD `DELETE /pd/api/v2/tso/keyspace-groups/{group_id}/split`
5. 重新加载 group catalog

另外，`group_split_patrol_loop` 会周期性为 split target 生成一次 TSO，以推动未被业务流量命中的 split target 尽快完成收敛。

### 10.3 Merge target

`merge_check_loop` 周期性扫描 merge target：

1. 只在本机 serving 该 merge target 时推进
2. 先确认所有 merge source 的 primary 已不存在
3. 读取 merge source 的持久化 timestamp
4. 用 `max(persisted_timestamps)` 计算 merge target 的 reset TSO
5. 调用 PD `DELETE /pd/api/v2/tso/keyspace-groups/{group_id}/merge`
6. 重新加载 group catalog

### 10.4 删除组清理

`deleted_group_cleaner_loop` 周期清理：

- 已从 catalog 消失
- 本地不再承载
- 未被 merge target 引用

的 group timestamp key。

### 10.5 并发保护

`finishing_splits` 和 `finishing_merges` 两个集合用于防止重复完成同一个 group 的状态迁移。

## 11. 对外接口

### 11.1 gRPC

同 Go 版 `tsopb.Tso` 服务兼容，核心方法：

- `Tso(stream TsoRequest) -> stream TsoResponse`
- `FindGroupByKeyspaceId`
- `GetMinTs`

要点：

- 先校验 cluster id。
- `Tso` 请求会先做 keyspace group 路由，再走对应本地 `ManagedGroup`。
- `FindGroupByKeyspaceId` 会携带 `mod_revision`，用于和 Go 客户端行为对齐。
- `GetMinTs` 会遍历本机所有 group，返回当前最小可见 TSO。

### 11.2 HTTP

基础接口：

- `/metrics`
- `/status`
- `/health`
- `/tso/api/v1/health`
- `/tso/api/v1/config`
- `/tso/api/v1/keyspace-groups/members`
- `/tso/api/v1/admin/reset-ts`
- `/tso/api/v1/admin/log`
- `/tso/api/v1/primary/transfer`

测试调试接口：

- `/tso/api/v1/debug/test/keyspace-groups/:group_id/reset-ts`
- `/tso/api/v1/debug/test/keyspace-groups/:group_id/resign-primary`
- `/tso/api/v1/debug/test/watch/keyspace-groups`

这些测试接口只有在 debug build 且显式启用测试开关时才会注册；release build 下直接禁用。

### 11.3 单端口复用

HTTP 和 gRPC 共用同一个监听端口。

请求分流规则：

- `HTTP/2 + Content-Type: application/grpc*` 走 gRPC
- 其余流量走 axum HTTP router

这样可以保持部署和服务发现简单。

## 12. 与 PD / etcd 的交互边界

### 12.1 etcd

etcd 是唯一状态存储，负责：

- cluster id
- keyspace group membership
- tso service registry
- primary / expected-primary 选举键
- persisted timestamp

### 12.2 PD

PD 只承担两个回调职责：

- 结束 split 状态
- 结束 merge 状态

Rust 侧通过 `backend-endpoints` 指向的 PD 地址发 HTTP `DELETE` 请求。

## 13. 可观测性

Prometheus 指标包括：

- `tso_requests_total`
- `tso_generation_errors_total`
- `tso_serving`
- `tso_logical`
- `tso_physical_ms`
- `tso_handle_duration`
- `pd_server_info`

日志使用 tracing，主要记录：

- watch 中断
- lease keepalive 异常
- timestamp 推进失败
- split/merge 收敛失败
- 主切换与优先级重平衡

## 14. 测试策略

测试分两层：

### 14.1 单元测试

覆盖：

- 配置解析与合并
- etcd path 兼容
- codec 编解码兼容
- oracle 时间戳算法
- 纯 helper / catalog / 路由 / 错误字符串

### 14.2 runtime 测试

使用嵌入式 etcd helper 驱动真实运行时行为，覆盖：

- HTTP/gRPC 基本联通
- 服务注册
- 选主
- 默认 group 主切换
- split/merge 相关行为
- group watch 和 deleted group cleaner

## 15. 关键实现取舍

### 15.1 为什么每个 group 一个 `ManagedGroup`

这样可以把选主、发号、租约、oracle 状态封装在 group 内部，避免复杂的共享状态机。

### 15.2 为什么 split/merge 不自己修改 membership

membership 的最终裁决仍由 PD 维护。Rust 侧只做可验证的局部收敛和状态完成回调，能显著降低实现复杂度和兼容性风险。

### 15.3 为什么需要 `expected-primary`

仅靠 `primary` 很难优雅表达“当前主应当让位给谁”。`expected-primary` 让主切换变成：

- 写入目标
- 当前主观察到变化后主动退出
- 目标节点自然竞选

这比强制覆盖 `primary` 更安全。

### 15.4 为什么测试接口默认关闭

这些接口只用于行为级测试，不应进入生产暴露面。release build 下直接禁止，可以降低误配置风险。

## 16. 当前实现边界

当前版本已经覆盖：

- etcd 路径与 value 编码兼容
- keyspace-group-aware 路由
- primary 选举与转移
- split / merge 状态收敛
- 共享端口上的 HTTP + gRPC
- runtime 行为测试

明确未包含：

- pprof
- 额外的故障注入 HTTP 接口

