# MemoryKV — 兼容 Redis 协议的内存 KV 存储引擎

[![C++17](https://img.shields.io/badge/C%2B%2B-17-blue)](https://en.cppreference.com/w/cpp/17)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-22%2F22%20passed-brightgreen)](.)

MemoryKV 是一个用 C++17 实现的高性能内存 KV 存储引擎，兼容 Redis RESP 协议。
支持分段锁 SkipList、epoll 并发网络、AOF 持久化、主从复制、Redis Cluster 分片、Pub/Sub、Sentinel 故障转移、MULTI/EXEC 事务。

## 架构概览

```
┌─────────────────────────────────────────────────────┐
│                   redis-cli / benchmark              │
│                    RESP 协议 (TCP)                    │
└───────────────────────┬─────────────────────────────┘
                        │
┌───────────────────────▼─────────────────────────────┐
│                     KVServer                         │
│  ┌──────────┐  ┌──────────────┐  ┌───────────────┐  │
│  │ Config   │  │ RESP Parser  │  │ AOF Writer    │  │
│  │ (CLI/    │  │ (粘包/半包)   │  │ (异步缓冲)     │  │
│  │  File)   │  └──────┬───────┘  └───────┬───────┘  │
│  └────┬─────┘         │                   │          │
│       │               │                   │          │
│  ┌────▼───────────────▼───────────────────▼───────┐  │
│  │              ThreadPool (8 workers)             │  │
│  └──────────────────────┬─────────────────────────┘  │
│                         │                            │
│  ┌──────────────────────▼─────────────────────────┐  │
│  │            ShardedSkipList (128 shards)         │  │
│  │  ┌──────────┐ ┌──────────┐     ┌──────────┐   │  │
│  │  │ SkipList │ │ SkipList │ ... │ SkipList │   │  │
│  │  │  + TTL   │ │  + TTL   │     │  + TTL   │   │  │
│  │  └──────────┘ └──────────┘     └──────────┘   │  │
│  └────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────┘
```

## 快速开始

```bash
# 编译
mkdir build && cd build
cmake .. && make -j$(nproc)

# 启动服务 (端口 6379)
./memory_kv

# 用 redis-cli 连接
redis-cli -p 6379 SET name MemoryKV
redis-cli -p 6379 GET name
# → "MemoryKV"

# 运行测试 (22/22 通过)
./test_kv

# 压测 (16 连接, 每连接 5000 次 SET)
./benchmark 16 5000 127.0.0.1 6379 set
```

## 支持的命令

| 命令 | 说明 |
|------|------|
| `SET key value [EX seconds]` | 设置键值，可选 TTL |
| `GET key` | 获取值 |
| `DEL key` | 删除键 |
| `EXISTS key [key ...]` | 检查键是否存在，返回存在数量 |
| `TTL key` | 查看剩余生存时间（-1=永久, -2=不存在） |
| `EXPIRE key seconds` | 为已有键设置过期时间 |
| `KEYS pattern` | 模式匹配键名（当前仅支持 `*` 全匹配） |
| `DBSIZE` | 当前键总数 |
| `FLUSHDB` | 清空所有数据 |
| `BGREWRITEAOF` | 触发 AOF 重写（压缩日志） |
| `SHUTDOWN [SAVE]` | 优雅关闭服务器（SAVE=强制保存） |
| `SUBSCRIBE channel [...]` | 订阅频道 |
| `UNSUBSCRIBE [channel ...]` | 退订频道（无参数=全部） |
| `PUBLISH channel message` | 发布消息到频道 |
| `PSUBSCRIBE pattern [...]` | 模式订阅（glob 匹配） |
| `PUNSUBSCRIBE [pattern ...]` | 退订模式 |
| `INCR key` | 整数值 +1（不存在则从 0 开始） |
| `DECR key` | 整数值 -1 |
| `INCRBY key N` | 整数值 +N |
| `DECRBY key N` | 整数值 -N |
| `MSET k1 v1 [k2 v2 ...]` | 批量设置键值 |
| `MGET k1 [k2 ...]` | 批量获取值 |
| `APPEND key value` | 字符串追加（不存在则创建） |
| `PING` | 心跳检测 |
| `INFO` | 服务器状态（QPS/命令计数/慢日志/Keyspace） |
| `SLOWLOG GET [n]` | 查询最近的慢查询 |
| `SLOWLOG LEN` | 慢查询条数 |
| `SLOWLOG RESET` | 清空慢日志 |
| `MULTI` | 开启事务（命令入队） |
| `EXEC` | 执行事务队列中的所有命令（原子性，排序锁多分片） |
| `DISCARD` | 放弃事务，清空命令队列 |

## 配置系统

三级优先级（后覆盖前）：**默认值 → 配置文件 → 命令行参数**

### 命令行

```bash
./memory_kv --port 6380 --shards 64 --threads 4 -q
```

| 参数 | 简写 | 默认值 | 说明 |
|------|------|--------|------|
| `--port` | `-p` | 6379 | 监听端口 |
| `--shards` | `-s` | 128 | 分片数 |
| `--threads` | `-t` | 8 | 线程池大小 |
| `--level` | | 18 | SkipList 最大层级 |
| `--aof-interval` | | 1000 | AOF 刷新间隔 (ms) |
| `--aof-batch` | | 1000 | AOF 强制刷新批大小 |
| `--quiet` | `-q` | false | 静默模式 |
| `--help` | `-h` | | 显示帮助 |

### 配置文件 (`memorykv.conf`)

```ini
# MemoryKV 配置文件 (key=value)
port=6380
shard_count=64
quiet=true
```

## 监控指标

### INFO 示例

```bash
$ redis-cli -p 6379 INFO
# Server
redis_version:6.0.0-memorykv
uptime_in_seconds:42

# Stats
total_commands_processed:15000
instantaneous_ops_per_sec:5234
peak_ops_per_sec:8000
cmd_set:5000
cmd_get:8000
...

# Keyspace
db0:keys=1024

# Slowlog
slowlog_len:3
```

### 慢日志

默认阈值 10ms，最大 128 条：

```bash
redis-cli SLOWLOG GET 5      # 最近 5 条慢查询
redis-cli SLOWLOG LEN         # 慢查询总数
redis-cli SLOWLOG RESET       # 清空
```

可通过 `metrics.h` 中 `slowlog_threshold_us` / `slowlog_max_len` 调整阈值和容量。

## 主从复制

类 Redis 2.8 协议实现，支持全量快照同步 + 流式增量复制。

```bash
# 主节点（默认端口 6379）
./memory_kv

# 从节点
./memory_kv --port 6380 --slaveof 127.0.0.1:6379
```

```bash
# 检查角色
redis-cli -p 6380 ROLE
# → 1) "slave" 2) "127.0.0.1" 3) (integer) 6379 4) "connected"

# 从节点只读保护
redis-cli -p 6380 SET key val
# → (error) READONLY You can't write against a read only replica
```

**同步流程：**

```
Slave                           Master
  │                                │
  ├── SYNC ──────────────────────►│
  │                                ├── +FULLRESYNC <run_id> 0
  │◄──────────────────────────────┤
  │                                ├── $<len>\r\n<snapshot>\r\n
  │◄──────────────────────────────┤
  │  [应用快照到内存]              │
  │                                │  [后续写命令自动广播]
  │◄── SET k v ──────────────────┤
  │◄── DEL k ────────────────────┤
  │◄── EXPIRE k s ──────────────┤
```

**设计要点：**
- SYNC 连接复用为流式复制通道，无需额外连接
- 快照格式兼容 AOF 命令（`SET key val [EX sec]`），一行一条
- 主节点写命令广播通过 `broadcast_write()` 推送到所有已注册从节点
- 失效从节点自动移除，不影响其他从节点

## Sentinel 自动故障转移

Sentinel 作为独立进程运行，监控主节点并在故障时自动执行故障转移。

```bash
# 启动 Sentinel
./memory_kv_sentinel --monitor mymaster 127.0.0.1 6379 1 \\
    --known-slave 127.0.0.1:6380 \\
    --known-slave 127.0.0.1:6381
```

**故障转移流程：**
1. Sentinel 定期 PING 主节点
2. 连续 N 秒无响应 → 判定 SDOWN
3. 从已知从节点中选出最佳候选（offset 最大的在线节点）
4. `SLAVEOF NO ONE` 提升为新的主节点
5. 其余从节点重新配置到新主节点
6. 继续监控新主节点

**设计要点：**
- 独立进程，不增加主/从节点负载
- `--known-slave` 手动指定从节点地址（生产环境自动发现）
- 故障转移后新主节点立即接管读写

## 核心设计决策

### 1. 为什么用 SkipList 而不是 Hash 表或 B+Tree？

- **范围查询能力**：SkipList 天然有序，为未来 `ZRANGE`/`ZRANK` 等命令铺路
- **并发友好**：插入/删除只影响局部指针，配合 shared_mutex 读多写少场景性能优秀
- **实现简洁**：~150 行核心逻辑，无复杂旋转/分裂操作
- Hash 表虽然 O(1) 但无法支持范围操作，B+Tree 实现复杂度高且并发控制更棘手

### 2. 为什么分片数是 128？

- **锁竞争公式**：并发冲突 ≈ O(N_threads / N_shards)
- 8 个工作线程 / 128 分片 → 理论冲突率仅 6.25%
- 更多分片（如 1024）收益递减，徒增内存开销（每个 SkipList 有独立的 header node 和过期检查线程）
- 128 是 `std::hash<std::string>` 值域与缓存行对齐的折中点

### 3. 为什么 AOF 用异步缓冲而不用每条 fsync？

- **性能优先**：每条 fsync 意味着每次写操作都需要磁盘 IO，QPS 从数十万降到数百
- **1 秒 / 1000 条刷新**：在崩溃丢失 ~1 秒数据和性能之间取得平衡
- **BGREWRITEAOF**：进程内重写（遍历当前快照写临时文件 + 原子 rename），避免了 fork() 在多线程环境中的死锁风险
- 需要更强持久性时，可配置为每条刷新（`flush_now()` 已暴露）

### 4. RESP 协议解析的粘包/半包处理

- 每个连接维护持久化的 `read_buf`（`std::string`），跨 `recv()` 调用累积数据
- `extract_commands()` 从缓冲区提取所有完整 RESP 命令，保留不完整尾部
- 64MB 缓冲区上限防止恶意客户端
- 这是从 v1 的一次性 `char[65536]` 缓冲区重构而来——v1 会在 TCP 分段时静默丢数据

## 性能数据

> 测试环境：WSL2 Ubuntu, Intel CPU, 128 分片, 8 线程

```
═══════════════════════════════════════════
          MemoryKV 压测汇总
═══════════════════════════════════════════
 场景     连接   操作数      耗时     QPS         错误
 ─────────────────────────────────────────
 SET     16     160,000    159ms   1,006,289     0
 GET     16     160,000    154ms   1,038,961     0
 SET     32     640,000    789ms     811,153     0
 GET     32     640,000    517ms   1,237,911     0
 SET     64     640,000    804ms     796,019     0
 ─────────────────────────────────────────
 峰值 SET: ~100 万 QPS   GET: ~124 万 QPS
═══════════════════════════════════════════
```

## 项目结构

```
MemoryKV/
├── common.h             # 共享工具 (current_time_ms)
├── config.h             # 配置系统 (CLI + 配置文件)
├── metrics.h            # 监控指标 (QPS / 慢日志)
├── skiplist.h           # 跳表核心 + TTL + 主动过期
├── sharded_skiplist.h   # Hash 分段锁包装器
├── kv_server.h          # epoll 服务端 + RESP 协议 + AOF 管理
├── replication.h        # 主从复制管理器
├── pubsub.h             # 发布/订阅消息系统
├── thread_pool.h        # 工作线程池
├── sentinel.h           # Sentinel 自动故障转移
├── sentinel_main.cpp    # Sentinel 进程入口
├── main.cpp             # 入口 (端口 6379, 128 分片)
├── main_1shard.cpp      # 对比入口 (单分片/全局锁)
├── benchmark.cpp        # epoll 并发压测工具
├── test_kv.cpp          # 单元测试 (22 个用例, 零外部依赖)
├── server.cpp           # 最初的 TCP 实验 (已被 kv_server 取代)
└── CMakeLists.txt       # CMake 构建配置
```

## 当前局限 & 路线图

- [x] **配置系统** — 三级优先级：默认值 → 配置文件 → 命令行
- [x] **监控指标** — INFO 命令（QPS/命令计数/慢日志/Keyspace） + SLOWLOG
- [x] **主从复制** — 全量快照同步 + 流式增量复制，从节点只读保护
- [x] **SLAVEOF / ROLE 命令** — 动态切换主从角色
- [x] **优雅关闭** — SIGTERM/SIGINT 信号处理 + SHUTDOWN 命令，连接排空、AOF 保存
- [x] **Sentinel 故障转移** — 独立 Sentinel 进程，故障检测 + 自动选主 + 从节点重配置
- [x] **Redis Cluster 分片** — 16384 slots + CRC16 路由 + MOVED 重定向
- [x] **MULTI/EXEC 事务** — 分片排序锁 + 原子批量执行 + AOF 批写
- [x] **更多 Redis 命令** — EXISTS, TTL, EXPIRE, KEYS, FLUSHDB, DBSIZE, INCR/DECR, MSET/MGET, APPEND
- [ ] **WATCH/UNWATCH** — 乐观锁 CAS 机制，事务前检测 key 版本变化
- [ ] **过期线程优雅退出** — `active_expire_check` 使用 `detach()`，进程退出时无清理
- [ ] **RESP 二进制安全** — 键/值含 `\\r\\n` 或 `\\0` 时协议解析可能异常
- [ ] **KEYS 通配符匹配** — 当前仅支持 `*`，需补 `?` 和 `[abc]`

## 事务设计

MULTI/EXEC 实现采用**排序多分片锁**策略，保证命令批量执行的原子性：

```
1. MULTI → 标记事务状态
2. 后续命令入队（返回 +QUEUED），不执行
3. EXEC →
   a) 扫描队列收集所有涉及的 key 的分片索引
   b) 按分片索引排序后逐一加锁（避免死锁）
   c) 批量执行所有命令（内部调用无锁 _impl 方法）
   d) 逆序解锁，批量写 AOF 和广播复制
   e) 返回数组响应
```

支持事务内命令：SET/GET/DEL/EXPIRE/TTL/INCR/INCRBY/DECR/DECRBY/APPEND/MSET/MGET/EXISTS

## License

MIT
