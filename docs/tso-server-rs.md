# TSO 微服务 Rust 重构设计

## 1. 背景

PD 当前已经采用微服务架构，TSO 是其中一个独立微服务。现有 Go 版本在长期运行中会受到 Go runtime 行为影响，尤其是在高并发、长生命周期、频繁分配与 goroutine 调度场景下，问题定位和运行稳定性成本较高。

本设计的目标是给出一个基于 Rust 的 `tso-server-rs` 方案，使其可以在不修改上层协议和元数据格式的前提下，完整替换现有 Go TSO 微服务。

替换后的 Rust 服务必须满足：

- 对外可作为 Go TSO 微服务的等价实现
- 继续通过 etcd 进行服务注册、primary 选举和持久化 timestamp 存储
- 继续复用 PD 中现有的 keyspace group 元信息、split/merge 流程和客户端发现机制
- 与 Go 版保持行为兼容、路径兼容、编码兼容和错误语义兼容

## 2. 目标

- 保持与 Go TSO 微服务相同的 gRPC 协议、HTTP 接口、etcd key 布局和 value 格式
- 支持默认 keyspace group 和非默认 keyspace group
- 支持 keyspace group split/merge 的状态收敛
- 支持服务注册、主切换、优先级重平衡、最小时间戳查询
- 保证单 group TSO 全局递增、唯一
- 让 TSO 热路径只依赖本地内存状态，尽量不触发分配、拷贝和远程 I/O
- 保持实现简单，避免引入不必要的抽象层

## 3. 非目标

- 不重写 PD 本体的 keyspace group 管理逻辑
- 不修改 PD、pd-client、etcd 中已有的元信息模型
- 不引入新的协调后端
- 不增加 pprof
- 不在 release build 中暴露测试调试接口

## 4. 设计原则

- 兼容优先：所有路径、编码和行为先对齐 Go 版，再考虑内部实现差异
- 简单优先：以明确的数据结构和状态机替代过度抽象
- 热路径最短：请求发号路径不做 JSON/protobuf 编码，不访问 etcd
- 单一职责：配置、编码、路径、oracle、服务状态、HTTP/gRPC 各自独立
- 明确边界：Rust 只接管 TSO 微服务职责，不侵入 PD 其它服务

## 5. 兼容性契约

### 5.1 外部接口兼容

Rust 版本必须继续提供与 Go 版一致的 gRPC 服务：

- `Tso`
- `FindGroupByKeyspaceID`
- `GetMinTS`

Rust 版本必须继续提供与 Go 版兼容的 HTTP 接口：

- `/metrics`
- `/status`
- `/health`
- `/tso/api/v1/health`
- `/tso/api/v1/config`
- `/tso/api/v1/keyspace-groups/members`
- `/tso/api/v1/admin/reset-ts`
- `/tso/api/v1/admin/log`
- `/tso/api/v1/primary/transfer`

测试调试接口只在 debug build 且显式开启测试开关时暴露：

- `/tso/api/v1/debug/test/keyspace-groups/:group_id/reset-ts`
- `/tso/api/v1/debug/test/keyspace-groups/:group_id/resign-primary`
- `/tso/api/v1/debug/test/watch/keyspace-groups`

### 5.2 etcd 路径兼容

必须保持以下 key 布局不变：

| 用途 | 路径 |
| --- | --- |
| cluster id | `/pd/cluster_id` |
| 服务注册前缀 | `/ms/{cluster_id}/tso/registry/` |
| 服务注册 key | `/ms/{cluster_id}/tso/registry/{service_addr}` |
| 默认 group primary | `/ms/{cluster_id}/tso/00000/primary` |
| 非默认 group primary | `/ms/{cluster_id}/tso/keyspace_groups/election/{group_id:05}/primary` |
| 默认 group expected-primary | `/ms/{cluster_id}/tso/00000/primary/expected_primary` |
| 非默认 group expected-primary | `/ms/{cluster_id}/tso/keyspace_groups/election/{group_id:05}/primary/expected_primary` |
| 默认 group timestamp | `/pd/{cluster_id}/timestamp` |
| 非默认 group timestamp | `/ms/{cluster_id}/tso/{group_id:05}/gta/timestamp` |
| keyspace group membership 前缀 | `/pd/{cluster_id}/tso/keyspace_groups/membership/` |
| keyspace group membership key | `/pd/{cluster_id}/tso/keyspace_groups/membership/{group_id:05}` |

默认 group 的 timestamp 继续走 legacy PD 路径，这是兼容切换和回滚的关键点，不能改。

### 5.3 etcd value 编码兼容

必须保持以下 value 编码不变：

| 用途 | 编码 |
| --- | --- |
| cluster id | 8 字节大端序 `u64` |
| persisted timestamp | 8 字节大端序 `u64(ns)` |
| service registry entry | JSON |
| keyspace group membership | JSON |
| primary value | protobuf `Participant` |
| expected-primary value | 原始地址字符串 |

JSON 字段名必须与 Go 版一致，包括：

- `name`
- `service-addr`
- `version`
- `git-hash`
- `deploy-path`
- `start-timestamp`
- `id`
- `user-kind`
- `split-state`
- `merge-state`
- `members`
- `keyspaces`
- `address`
- `priority`
- `split-source`
- `merge-list`

### 5.4 行为兼容

Rust 版本必须保持以下行为语义：

- group 0 是默认 keyspace group
- 默认 group 在 etcd 中不存在时，服务端本地自动合成默认 group
- `FindGroupByKeyspaceID` 需要返回与 Go 版兼容的 `mod_revision`
- 默认 group 支持 primary transfer
- split target 在 split 完成前不能落后于 split source
- merge target 在 merge 完成前拒绝正常发号
- 删除后的非默认 group 需要最终清理其 timestamp key

## 6. 重构后的总体方案

Rust 版本仍然是单进程多 keyspace group 的服务。进程级状态由 `AppState` 统一管理，每个本地承载的 keyspace group 对应一个 `ManagedGroup`。

```text
+---------------------------------------------------+
|                   tso-server-rs                   |
|                                                   |
|  +---------------------------------------------+  |
|  |                 AppState                    |  |
|  |---------------------------------------------|  |
|  | config / cluster_id / etcd client           |  |
|  | routing catalog / tso node catalog          |  |
|  | local group handles / deleted groups        |  |
|  | transition guards / metrics / shutdown      |  |
|  +---------------------------------------------+  |
|                    |                              |
|        +-----------+-----------+                  |
|        |                       |                  |
|  +-----v-----+           +-----v-----+            |
|  | Managed   |           | Managed   |            |
|  | Group(0)  |    ...    | Group(N)  |            |
|  |-----------|           |-----------|            |
|  | election  |           | election  |            |
|  | allocator |           | allocator |            |
|  | oracle    |           | oracle    |            |
|  | leadership|           | leadership|            |
|  +-----------+           +-----------+            |
|                                                   |
|  shared listener: HTTP + gRPC on one port         |
+--------------------------+------------------------+
                           |
               +-----------+-----------+
               |                       |
           +---v---+               +---v---+
           | etcd  |               |  PD   |
           +-------+               +-------+
```

该方案保留 Go 版的核心协作方式：

- etcd 是唯一的协调与持久化介质
- PD 继续负责 keyspace group 元信息和 split/merge 生命周期管理
- Rust 只负责 TSO 微服务本身

## 7. 模块划分

### 7.1 `config.rs`

负责：

- CLI + TOML 配置解析
- 默认值填充
- 配置归一化
- 测试专用开关约束

关键要求：

- 字段名、默认值、duration 格式都要与 Go 版兼容
- release build 下禁止开启测试专用 endpoint 和 fast timer

### 7.2 `path.rs`

负责所有 etcd 路径拼接逻辑。该模块的职责必须极小且稳定，因为路径兼容性是整个替换方案的根基。

### 7.3 `codec.rs`

负责：

- timestamp 编解码
- registry entry 编解码
- keyspace group 编解码
- participant protobuf 编解码

该模块必须保证 wire format 与 Go 版完全一致。

### 7.4 `oracle.rs`

负责单个 allocator 的内存时间戳窗口管理：

- `sync_timestamp`
- `update_timestamp`
- `generate`
- `reset`
- `compose_tso`

这是 TSO 热路径的核心状态机。

### 7.5 `server.rs`

负责：

- `AppState`
- `ManagedGroup`
- primary 选举与主切换
- group snapshot/watch
- registry snapshot/watch
- split/merge 收敛
- HTTP 和 gRPC 服务
- service registry keepalive

### 7.6 `main.rs`

负责：

- 读取配置
- 初始化日志
- 启动服务

## 8. 进程级状态模型

`AppState` 维护进程共享状态：

- 配置
- cluster id
- etcd client
- PD HTTP client
- routing catalog
- tso node catalog
- 当前节点本地承载的 group handles
- deleted group 集合
- split/merge 结束保护集合
- metrics
- service registry lease
- shutdown 信号

进程级后台循环包括：

- keyspace group watch
- tso registry watch
- primary priority rebalance
- merge check
- split patrol
- deleted group cleaner
- service registry lease keepalive

## 9. Group 级状态模型

每个 `ManagedGroup` 独立持有：

- group id
- participant 信息
- 配置引用
- etcd client
- timestamp store
- `OracleState`
- leadership cache
- request synced 标志
- group 级 shutdown

每个 group 启动两类后台任务：

- election loop
- allocator loop

这样做的好处是：

- group 之间互不干扰
- 每个 group 的主状态、内存时间戳窗口和请求语义都可以局部推理
- 不需要在热路径上引入复杂的共享调度器

## 10. 启动与关闭流程

### 10.1 启动

1. 加载配置并校验。
2. 连接 etcd。
3. 从 `/pd/cluster_id` 读取 cluster id。
4. 拉取 keyspace group snapshot，构建 `RoutingCatalog`。
5. 拉取 tso node registry snapshot，构建 `TsoNodeCatalog`。
6. 注册当前服务到 etcd registry，并绑定 lease。
7. 为当前节点负责的 keyspace group 创建 `ManagedGroup`。
8. 启动进程级和 group 级后台循环。
9. 在一个端口上同时提供 HTTP 和 gRPC。

### 10.2 关闭

1. 广播 shutdown。
2. 关闭所有本地 group。
3. revoke service registry lease。
4. 各 group 在关闭时主动 resign primary。

## 11. 路由与 group 生命周期

### 11.1 RoutingCatalog

`RoutingCatalog` 维护：

- `groups: group_id -> KeyspaceGroup`
- `keyspace_lookup: keyspace_id -> group_id`
- `mod_revision`

请求路由规则：

1. 先检查 `requested_group_id` 是否合法。
2. 如果指定 group 存在且包含该 keyspace，则直接使用。
3. 否则回退到 `keyspace_lookup`。
4. 若请求的是默认 group 且仍未找到，则回退到默认 group。
5. 否则返回 `keyspace not assigned`。

### 11.2 本地 group 句柄收敛

`apply_group_snapshot` 根据最新 snapshot 收敛本地 `ManagedGroup` 集合：

- 对“属于本机”的 group 创建句柄
- 对已不属于本机的 group 关闭句柄
- 对已被删除的非默认 group 标记为待清理

这里不做细粒度增量 patch，而是将 catalog 视为快照整体替换，降低状态机复杂度。

## 12. primary 选举设计

### 12.1 两把键

每个 keyspace group 使用两把 etcd 键：

- `primary`
- `expected-primary`

语义分工：

- `primary` 表示当前 etcd 视角下的 leader
- `expected-primary` 表示当前被允许继续 serving 的 leader

只有同时满足以下条件时才算真正 serving：

- 抢到 `primary`
- 初始化 timestamp 成功
- 成功写入 `expected-primary`

### 12.2 抢主流程

`campaign_primary` 的过程：

1. 检查 `expected-primary` 是否已指向其他节点
2. 检查当前 split 状态是否允许 campaign
3. 申请 primary lease
4. 通过 `CreateRevision(primary_key) == 0` 的 txn 抢主
5. 初始化本地 oracle
6. 申请 expected-primary lease
7. 写入 expected-primary = self
8. 进入 `serving = true`

### 12.3 观测状态

`observe_primary` 将当前状态分成：

- `Missing`
- `Other`
- `ServingSelf`
- `ServingSelfWithoutExpected`
- `StaleSelf`

这样可以把选主、等待、失效和异常收敛拆成明确分支，而不是混在一个大状态机里。

### 12.4 主切换

主切换不直接覆盖 `primary`，而是通过更新 `expected-primary` 实现：

1. 当前 primary 更新 expected-primary 为目标节点
2. 当前主在 watch 到 expected-primary 变化后主动 resign
3. 目标节点自然通过 election loop 抢到 `primary`

这个方案比强行改写 `primary` 更安全，也更接近 Go 版语义。

### 12.5 优先级重平衡

进程级 `primary_priority_check_loop` 周期检查：

- 当前 group 是否由本机 serving
- group 是否处于普通状态
- 是否存在更高优先级且存活的成员

若存在则触发 primary transfer。

## 13. TSO 分配设计

### 13.1 时间戳格式

与 Go 版一致：

- 物理部分：毫秒
- 逻辑部分：低 18 bit

编码公式：

```text
tso = (physical_ms << 18) | logical
```

### 13.2 OracleState

每个 group 使用一个 `OracleState`，内部维护：

- `physical_ms`
- `logical`
- `last_saved_ms`
- `initialized`

### 13.3 初始化与持久化

`initialize` 流程：

1. 从 etcd 读 persisted timestamp
2. 计算新的时间戳窗口
3. 立即把新的保存上界写回 etcd

写 etcd 时会校验：

- 当前节点仍然是 primary
- persisted timestamp 不能倒退
- CAS 条件成立

### 13.4 热路径

正常请求发号路径是：

1. 路由到 group
2. 检查 group 是否 serving
3. 读/改 `OracleState`
4. 返回 protobuf `Timestamp`

热路径上不做：

- etcd 访问
- JSON 编码
- group 元信息查询之外的远程操作

### 13.5 周期推进

`allocator_loop` 按 `tso_update_physical_interval` 周期推进：

- 若物理时间需要推进，则更新 physical
- 若 logical 使用过半，也主动推进 physical
- 若窗口接近持久化上界，则先写 etcd 再继续服务

如果推进失败，则当前 primary 主动 resign，避免在不一致状态下继续发号。

### 13.6 Reset TSO

reset 时保持与 Go 版一致的约束：

- 不允许倒退，除非显式忽略
- 不允许超过最大 gap，除非跳过上界检查
- 如有必要，先扩展持久化窗口

## 14. Split / Merge 状态机

### 14.1 总体原则

Rust 版本不重新设计 split/merge 元信息模型，只负责：

- 识别 PD 已写入的 split/merge 状态
- 在本地完成时间戳收敛
- 条件满足后回调 PD 完成状态清理

### 14.2 Split

split target 的关键约束：

- 不能独立于 split source 抢主
- 必须先让自己的 TSO 严格大于 split source
- 完成后由 PD 清理 split 状态

实现方式：

1. `route_tso_request` 发现目标 group 是 split target
2. 调用 `reconcile_split_target`
3. 读取 source/target 最小时间戳
4. 如果 target 落后，则 reset target
5. 调用 PD `DELETE /pd/api/v2/tso/keyspace-groups/{id}/split`
6. reload group catalog

另外，`group_split_patrol_loop` 会周期性触发 split target 发一个最小请求，避免没有真实流量时 split 状态长期悬挂。

### 14.3 Merge

merge target 的关键约束：

- merge 期间拒绝普通发号
- 必须等待所有 merge source primary 消失
- 最终以 merge source 的 persisted timestamp 最大值作为 merge target 的重置基线

实现方式：

1. `merge_check_loop` 周期扫描 merge target
2. 仅在本机 serving 该 target 时推进
3. 检查 merge source 是否还存在 primary
4. 读取所有 merge source persisted timestamp
5. reset merge target
6. 调用 PD `DELETE /pd/api/v2/tso/keyspace-groups/{id}/merge`
7. reload group catalog

### 14.4 删除组清理

`deleted_group_cleaner_loop` 最终删除不再使用的非默认 group timestamp key，避免 etcd 残留长期累积。

### 14.5 并发保护

使用两个集合防止重复完成：

- `finishing_splits`
- `finishing_merges`

这保证同一个 group 的完成回调不会被并发执行多次。

## 15. HTTP 与 gRPC 设计

### 15.1 单端口复用

HTTP 和 gRPC 共用一个监听端口。

分流规则：

- `HTTP/2 + Content-Type: application/grpc*` 走 gRPC
- 其它请求走 HTTP router

优点：

- 部署更简单
- 服务发现地址唯一
- 行为上更接近现有微服务

### 15.2 gRPC 请求路径

`Tso` 请求处理流程：

1. 检查 cluster id
2. 路由到目标 keyspace group
3. 如有 split/merge 特殊状态，先执行对应收敛逻辑
4. 从目标 group 生成 timestamp
5. 返回响应

`FindGroupByKeyspaceID` 和 `GetMinTS` 也都依赖当前 catalog 和本地 group 状态，不引入额外存储层。

## 16. 可观测性

Rust 版本继续导出 Prometheus 指标，包括：

- 请求总数
- 发号错误数
- 当前是否 serving
- 当前 physical/logical
- TSO 处理耗时
- server info

日志继续使用结构化日志，重点覆盖：

- 选主失败
- watch 中断
- lease keepalive 异常
- timestamp 推进失败
- split/merge 收敛失败
- 主切换与优先级重平衡

## 17. 性能考虑

核心性能策略：

- 不在请求热路径上访问 etcd
- 不在热路径做 JSON/protobuf 编码转换
- 用 `parking_lot::Mutex` 保护 group 内部 oracle 状态
- group 元信息使用 snapshot 替换，避免请求时复制大结构
- 周期任务处理持久化和后台修复，避免把慢路径带进请求路径

关键热点是单 group 的 `oracle.generate`，必须保证临界区尽可能短。

## 18. 失败处理与恢复

系统必须对以下故障具备自恢复能力：

- primary lease 丢失
- expected-primary lease 丢失
- etcd watch 中断
- etcd keepalive 中断
- timestamp 持久化冲突
- group snapshot 更新引起的本地 group 重建

通用策略是：

- 本地状态失去可信度时主动 resign
- watch 中断后重建 snapshot
- 由后续 election loop 和后台任务自然恢复

## 19. 迁移与替换策略

建议按以下阶段推进：

### Phase 1

- 完成默认 group TSO 功能
- 跑通基础 gRPC/HTTP
- 验证 etcd registry、primary election、timestamp persistence

### Phase 2

- 接入 keyspace group catalog
- 支持非默认 group
- 支持 `FindGroupByKeyspaceID` 和 `mod_revision`
- 支持 primary transfer

### Phase 3

- 实现 split/merge 状态收敛
- 对齐 `tests/integrations/mcs/tso` 行为
- 补齐 runtime tests

### Phase 4

- 灰度部署
- 观察主切换、重启、split/merge、etcd 抖动场景
- 验证可回滚

## 20. 风险

- 默认 group timestamp 使用 legacy path，任何修改都会破坏兼容回滚
- split/merge 依赖 PD HTTP 回调，若回调缺失会导致元信息状态无法收敛
- `mod_revision` 语义如果不对，会影响客户端路由刷新
- lease keepalive 行为必须稳健，否则会导致频繁 resign
- 运行时测试需要真实覆盖选主、转主、split/merge，单元测试不够

## 21. 验收标准

Rust 版本可以视为具备替换 Go 微服务条件，至少要满足：

- gRPC、HTTP、etcd 路径和值格式对齐
- `tests/integrations/mcs/tso` 行为级测试对齐
- 默认 group 和非默认 group 均可稳定发号
- split/merge 可自动完成状态收敛
- primary transfer 和优先级重平衡可工作
- 重启、主切换、watch 中断后可以自动恢复
- release build 下不暴露测试调试接口

## 22. 当前代码映射

当前仓库中的 Rust 实现主要对应关系如下：

- `tso-server-rs/src/config.rs`
- `tso-server-rs/src/path.rs`
- `tso-server-rs/src/codec.rs`
- `tso-server-rs/src/oracle.rs`
- `tso-server-rs/src/server.rs`
- `tso-server-rs/tests/runtime.rs`

其中：

- `AppState` 对应进程级状态
- `ManagedGroup` 对应单 group allocator
- `RoutingCatalog` 和 `TsoNodeCatalog` 对应两类运行期目录快照
- `OracleState` 对应单 group timestamp window

## 23. 结论

本重构方案不是重新发明一套 TSO 系统，而是在保持 Go TSO 微服务外部契约不变的前提下，用 Rust 重写其内部执行模型。

它的关键不是“Rust 写得多快”，而是：

- 是否能在协议和元数据层面做到完全兼容
- 是否能在主切换、split/merge、恢复路径上保持 Go 版语义
- 是否能把热路径稳定收敛为低分配、低复制、少依赖的内存操作

只要上述兼容性、不变量和验收标准满足，`tso-server-rs` 就可以作为 Go TSO 微服务的等价替代实现投入生产。
