# treedb

[![Release](https://img.shields.io/github/v/release/TechWander/treedb?style=flat-square)](https://github.com/TechWander/treedb/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](https://www.apache.org/licenses/LICENSE-2.0)
[![Protocol](https://img.shields.io/badge/protocol-v9-6f42c1?style=flat-square)](DESIGN.md)
[![GitHub](https://img.shields.io/badge/GitHub-TechWander%2Ftreedb-181717?style=flat-square&logo=github)](https://github.com/TechWander/treedb)
[![Gitee](https://img.shields.io/badge/Gitee-techwanderer%2Ftreedb-c71d23?style=flat-square)](https://gitee.com/techwanderer/treedb)

[中文](README.md) · [English](README.en.md)

> **treedb 是一个纯 Rust 的元数据引擎：POSIX 树语义 + 通用表 + WAL/checkpoint，一个 server binary 即可运行。** 在同机同盘三臂基准中，单连接 `pipeline=32` 的 `lookup` / `readdir` 分别达到 PostgreSQL 的 **76.8× / 35.9×**；64 连接 `readdir` 达到 SQLite 的 **68.9×**。

基准采集使用 treedb `v0.3.6`，当前版本为 `v0.10.0`。完整口径、原始数据与限制见[性能章节](#性能对比同机同盘三臂实测)。

## 为什么是 treedb

很多系统的瓶颈并不是 SQL，而是**大量小对象、高频点查、目录遍历和万级常驻连接**。传统关系库为每条连接付出进程成本，为每次事务付出 WAL flush；嵌入式数据库又没有跨进程服务能力。

treedb 把这件事拆成三条明确的设计：

- **一个进程**：`epoll` 前端 + 多读 worker + 唯一提交线程。
- **一个二进制**：默认构建只依赖 `libc + thiserror`，运行时不要求 PostgreSQL、SQLite 或外部服务。
- **一个提交点**：跨连接 group commit 把一批 WAL 记录合并成一次 fsync，已 ack 的写入仍可崩溃恢复。

它不是 SQL 数据库的通用替代品，而是面向元数据负载的专用引擎。

### 核心卖点

- **高性能读路径**：单连接 `pipeline=32`，`lookup` **76.8×**、`readdir` **35.9×** PostgreSQL。
- **高并发目录遍历**：64 连接 `pipeline=32`，`readdir` **2.65M ops/s**，为 PostgreSQL 的 **14.2×**、SQLite 的 **68.9×**。
- **单 binary 部署**：默认无外部数据库服务；server、CLI、benchmark 与运维工具都由同一套 Rust 代码构建。
- **crash-safe**：CRC32 WAL + checkpoint + crash replay；`kill -9` 回归覆盖已确认写入不丢失。
- **group commit**：64 并发写路径中，一轮提交只付一次 fsync，把磁盘延迟摊到多个请求。
- **pipeline**：一次往返发送多个请求，显著降低小请求的协议与调度成本。
- **多 worker 并行读**：默认 `min(8, 核数/2)`；写仍由唯一提交线程定序。
- **可选认证与加密**：共享密钥握手 + ChaCha20-Poly1305 记录层，默认关闭，可显式强制。

## 架构：快在哪里

```mermaid
flowchart LR
    C["Clients<br/>CLI · SDK · your service"] -->|"binary protocol v9"| NET["epoll frontend"]

    subgraph SRV["treedb-server · one process"]
        NET --> RO["Read workers × N"]
        RO --> MEM[("In-memory state")]
        NET --> CQ["Commit queue"]
        CQ --> GC["Group commit<br/>merge WAL records"]
        GC --> SYNC["One fsync per batch"]
        SYNC --> WAL[("CRC32 WAL")]

        MEM --> TREE["POSIX tree"]
        MEM --> TABLE["Generic tables"]

        WAL --> CP["Checkpoint"]
        CP --> SNAP[("Snapshot")]
        WAL -.->|crash replay| MEM
        SNAP -.->|restart| MEM
    end

    style GC fill:#fff3cd,stroke:#d39e00,stroke-width:2px
```

读请求直接进入内存状态机；写请求经过唯一提交线程。**Group commit 是写路径的关键合并点**：同一轮到达的多个连接写请求共享一次 WAL fsync，而不是每个连接各付一次磁盘延迟。checkpoint 把稳定状态落到快照，崩溃后由快照加尾日志恢复。

协议、持久化格式与语义边界的完整说明见 [DESIGN.md](DESIGN.md)。

## 性能对比：同机、同盘、三臂实测

以下数据来自 [DESIGN.md](DESIGN.md) §7.13 与 [benches/results/final.tsv](benches/results/final.tsv)。`ops/s` 越高越好；倍率按同一行吞吐计算。

| op | conns / pipeline | treedb ops/s | PostgreSQL 12.22 | SQLite 3.31.1 | vs PG | vs SQLite |
|---|---:|---:|---:|---:|---:|---:|
| `lookup` | 1 / 1 | 45,317 | 4,710 | **252,158** | 9.62× | **0.18×** |
| `lookup` | 1 / 32 | **569,676** | 7,415 | 715,462 | **76.83×** | 0.80× |
| `readdir` | 1 / 32 | **142,575** | 3,972 | 50,348 | **35.90×** | 2.83× |
| `lookup` | 64 / 32 | **5,251,278** | 308,636 | 265,272 | **17.01×** | **19.80×** |
| `readdir` | 64 / 32 | **2,650,590** | 186,909 | 38,460 | **14.18×** | **68.92×** |
| `create` | 64 / 1 | **11,746** | 1,881 | 24 | **6.24×** | **489.42×** |
| `write` | 64 / 1 | **12,033** | 1,052 | 28 | **11.44×** | **429.75×** |
| `create` | 64 / 32 | 47,503 | 32,857 | 732 | **1.45×** | 64.89× |
| `write` | 64 / 32 | 59,452 | 10,626 | 735 | **5.59×** | 80.89× |

### 测试条件

- 2026-11-20 采集；同一台 128 核主机、同一块 `/dev/sdb1` XFS 机械盘，客户端与服务端均走 loopback。
- treedb `v0.3.6`，`workers=8`，`durability=group`。
- PostgreSQL `12.22`，`fsync=on`、`synchronous_commit=on`。
- SQLite `3.31.1`，`journal_mode=WAL`、`synchronous=FULL`。
- 每格 3 秒；线程数 = 连接数；每个连接使用独立命名空间并预热 500 条文件；建连与预热不计入计时窗。
- `pipeline=32` 在 treedb 侧是一次往返 32 个请求；在 PG/SQLite 侧是一个事务 32 条语句。两者摊薄 fsync 的机制不同。
- 这张表不是同核 A/B；单核、同核对照见 [benches/sc_ops.sh](benches/sc_ops.sh)。

### 怎么读这些数字

- **对 PostgreSQL，24 格全胜**；最小倍率是 `create` 64/32 的 **1.45×**，最大是 `lookup` 1/32 的 **76.83×**。
- **SQLite 在单连接 `lookup` 上更快**：它是进程内库，没有 TCP 与跨进程协议成本。这一格说明的是部署形态差异，不是引擎快慢。
- SQLite 的 64 连接写低分主要反映单写者、busy 等待与每次 sync 的并发上限，不能简单当成引擎速度结论。
- 这是单次采集，只有量级意义；PG 自身抖动可达 ±40%。treedb 三臂列未在 `v0.10.0` 上重跑，因此不把历史倍率当成当前版本的精度承诺。

## Quick Start

要求：Rust 1.88 以上的工具链（edition 2021）。默认构建不需要 PostgreSQL 或 SQLite。

### 1. 安装

```sh
git clone https://github.com/TechWander/treedb.git
cd treedb
cargo install --path . --locked
```

### 2. 启动服务

```sh
treedb-server --dir ./treedb-data --listen 127.0.0.1:7777
```

服务默认绑定回环地址、使用 `durability=group`。数据目录不存在时会创建。

### 3. 用 CLI 写入第一张表

另开一个终端：

```sh
treedb-cli --addr 127.0.0.1:7777 table create people name age
treedb-cli --addr 127.0.0.1:7777 row put people alice Alice 30
treedb-cli --addr 127.0.0.1:7777 row get people alice
treedb-cli --addr 127.0.0.1:7777 table list --rows
```

也可以进入交互式 shell：

```sh
treedb-cli --addr 127.0.0.1:7777 shell
```

### 4. 用 Rust client 操作 POSIX 树

在 `Cargo.toml` 中加入：

```toml
treedb = { git = "https://github.com/TechWander/treedb.git", tag = "v0.10.0" }
```

```rust
use treedb::engine::{Op, Reply};
use treedb::net::Client;

fn main() -> treedb::Result<()> {
    let mut client = Client::connect("127.0.0.1:7777", 3000)?;

    let Reply::View { id, root } = client.call(&Op::CreateView {
        name: b"demo".to_vec(),
    })? else {
        panic!("expected View");
    };

    client.call(&Op::Create {
        view: id,
        parent: root,
        name: b"hello.txt".to_vec(),
        mode: 0o644,
        uid: 1000,
        gid: 1000,
    })?;

    let Reply::Node(node) = client.call(&Op::Lookup {
        view: id,
        parent: root,
        name: b"hello.txt".to_vec(),
    })? else {
        panic!("expected Node");
    };

    println!("ino={}", node.ino);
    Ok(())
}
```

`Client::connect` 会先完成协议版本协商；需要认证时使用 `Client::connect_auth`。API 实现见 [src/net/client.rs](src/net/client.rs)。

## 特性一览

协议 v9 共有 46 个 op / 25 个 Reply，条数是常量 `OP_COUNT` / `REPLY_COUNT`。

| 领域 | 能力 |
|---|---|
| POSIX 元数据 | view、目录树、`lookup`、`create`、`mkdir`、`symlink`、hard link、`rename`、`unlink`、`readdir`、`ReadDirPlus`、inode lock、内容引用账本 |
| 通用表 | `TableDef` / `ColumnDef`、`RowPut` / `RowGet` / `RowList` / `RowRange` / `RowDelete`、唯一索引、条件写/CAS、原子 `Batch`、同值消除 |
| 持久化 | CRC32 WAL、checkpoint、crash replay、`group` / `always` / `never` 三档 durability |
| 并发模型 | 单进程 `epoll`、多前端 worker 并行读、唯一提交线程定序、pipeline、group commit |
| 运维 | `treedb-cli`、Prometheus 指标、只读副本、在线 backup、离线 dump/load、WAL 归档与 PITR、快照迁移 |
| 安全 | 可选共享密钥认证、可选 ChaCha20-Poly1305 AEAD 记录层、`--require-secure` |
| 客户端无关 | 自定义二进制协议 v9；Rust client 与 CLI 开箱即用，其他语言可按协议接入 |

## 与 PostgreSQL / SQLite 如何选型

**选 treedb**，当你的核心负载是元数据：大量小对象、高频点查、目录遍历、万级常驻连接，并且愿意使用明确的 op 级 API 而不是 SQL。

**选 PostgreSQL**，当你需要 SQL、JOIN、聚合、即席查询、复杂事务、成熟生态或大量现成工具。treedb 不试图覆盖这些能力。

**选 SQLite**，当应用是单进程、嵌入式、单写者，且不需要跨进程服务。它在进程内点查上非常快；代价是并发写与多进程服务需要自行解决。

treedb 的价值不是“又一个轮子”，而是把元数据负载的连接模型、协议和提交路径做成一个可测量、可部署的专用引擎。

## Benchmark 复现

所有脚本都从仓库根目录运行。三臂脚本需要私有 PostgreSQL 12 实例；单核脚本需要 PostgreSQL 12 二进制（会初始化 `.pgref`）。不要指向生产集群。

### 三臂对比

```sh
cargo build --release --features postgres-compat

# 私有 PG 12：127.0.0.1:54391，fsync=on，synchronous_commit=on
# 另需 psql 与 sqlite3 CLI
SECS=5 \
OPS="lookup readdir create write" \
CONNS="1 8 64" \
PIPES="1 32" \
OUT=benches/results/my_three_way.tsv \
RAW=benches/results/my_three_way_raw.log \
bash benches/three_way.sh
```

脚本说明见 [benches/three_way.sh](benches/three_way.sh)。仓库中用于生成与校验文档表格的脚本是 [benches/three_way_table.py](benches/three_way_table.py)：

```sh
python3 benches/three_way_table.py --check
python3 benches/three_way_table.py --selftest
```

`--check` 校验仓库里已提交的 `final.tsv` 与两份原始采集是否自洽；`--selftest` 用注入错误验证校验器确实会失败。

### 单核 A/B 与通用表基准

```sh
# treedb workers=1 与 PG 钉在同一个核上
PGPORT=54390 bash benches/sc_ops.sh 3 3 lookup readdir create write

# 通用表九条路径，无需 PG
SECS=5 CONNS=64 PIPE=32 REPS=3 bash benches/bench_rows.sh
```

更多结果位于 [benches/results/](benches/results/)，机制解释见 [DESIGN.md](DESIGN.md) §7。

## 当前边界

treedb 对能力边界采取显式拒绝，而不是静默降级：

- **没有 SQL**：没有 JOIN、聚合、排序或会话级 `BEGIN/COMMIT`；`Op::Batch` 是请求级原子批。
- **没有数据面**：文件字节由客户端保存，引擎只管理元数据与内容引用。
- **认证不等于授权**：共享密钥与 AEAD 保护“谁连接”和“传输机密性”，但通过认证的连接仍拥有全部 46 个 op 的权限；没有按 op / view 的权限矩阵、配额或审计归属。
- **没有同步复制与自动 failover**：副本是 pull 式异步只读副本，`--promote` 是人工离线步骤。
- **全内存状态**：单实例写吞吐受唯一提交线程限制，进一步扩展需要接入方分片。
- **备份仍有缺口**：支持整份在线/离线备份与 PITR 归档；尚无增量备份、加密备份和归档保留策略。

## Roadmap

方向性规划，不代表具体版本承诺：

- 按 view / op 的授权与多租户控制。
- 增量备份、加密备份与归档保留策略。
- 运维体验：`stats --watch`、按表过滤 dump、shell completion 与 man page。
- 多实例分片的路由、备份与运维指南。

## Contributing

Issue 和 PR 都欢迎。提交前请至少运行：

```sh
cargo test --release                               # 默认档 344 passed / 0 failed / 4 ignored
cargo test --release --features postgres-compat        # 380 passed / 0 failed / 14 ignored
```

默认依赖门由 [tests/independence.rs](tests/independence.rs) 守护：引擎本体应保持仅依赖 `libc + thiserror` 与标准库。性能相关 PR 请同时提供测试条件、原始输出和复现命令，避免把不同机器、不同盘、不同 pipeline 口径混在一张表里。

- 问题反馈：[GitHub Issues](https://github.com/TechWander/treedb/issues)
- 镜像仓库：[Gitee](https://gitee.com/techwanderer/treedb)

## License

[Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0)，完整文本见仓库根目录的 [`LICENSE`](LICENSE)。
