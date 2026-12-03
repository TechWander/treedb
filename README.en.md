# treedb

[![Release](https://img.shields.io/github/v/release/TechWander/treedb?style=flat-square)](https://github.com/TechWander/treedb/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](https://www.apache.org/licenses/LICENSE-2.0)
[![Protocol](https://img.shields.io/badge/protocol-v9-6f42c1?style=flat-square)](DESIGN.md)
[![GitHub](https://img.shields.io/badge/GitHub-TechWander%2Ftreedb-181717?style=flat-square&logo=github)](https://github.com/TechWander/treedb)
[![Gitee](https://img.shields.io/badge/Gitee-techwanderer%2Ftreedb-c71d23?style=flat-square)](https://gitee.com/techwanderer/treedb)

[English](README.en.md) · [中文](README.md)

> **TL;DR — treedb is a pure-Rust metadata engine with POSIX tree semantics, generic tables, and WAL/checkpoint persistence, deployed as a single server binary.** In a same-machine, same-disk three-way benchmark, single-connection `pipeline=32` reached **76.8× / 35.9×** PostgreSQL throughput for `lookup` / `readdir`; 64-connection `readdir` reached **68.9×** SQLite.

The benchmark was collected with treedb `v0.3.6`; the current release is `v0.10.0`. See the [performance section](#performance-same-machine-same-disk-three-way-benchmark) for full conditions, raw data, and limitations.

## Why treedb

Many systems are not bottlenecked by SQL. They are bottlenecked by **large numbers of small objects, frequent point lookups, directory walks, and tens of thousands of persistent connections**. General-purpose databases pay process overhead per connection and a WAL flush per transaction; embedded databases do not provide a cross-process service.

treedb starts from three explicit design choices:

- **One process**: an `epoll` frontend, multiple read workers, and one commit thread.
- **One binary**: the default build depends only on `libc + thiserror` and requires no PostgreSQL, SQLite, or external service at runtime.
- **One commit point**: group commit merges WAL records across connections into one fsync per batch while preserving crash recovery for acknowledged writes.

It is not a drop-in replacement for SQL. It is a purpose-built engine for metadata-shaped workloads.

### Highlights

- **Fast read path**: single-connection `pipeline=32` reaches **76.8×** PostgreSQL on `lookup` and **35.9×** on `readdir`.
- **High-concurrency directory walks**: 64 connections with `pipeline=32` reach **2.65M ops/s** on `readdir` — **14.2×** PostgreSQL and **68.9×** SQLite.
- **Single-binary deployment**: no external database service; server, CLI, benchmarks, and maintenance tools are built from the same Rust codebase.
- **Crash-safe**: CRC32 WAL + checkpoint + crash replay; `kill -9` regressions cover acknowledged-write durability.
- **Group commit**: concurrent writes share one WAL fsync per commit batch instead of paying disk latency per connection.
- **Pipeline**: send multiple requests in one round trip to reduce protocol and scheduling overhead for small operations.
- **Parallel read workers**: defaults to `min(8, cores/2)`; writes remain ordered by a single commit thread.
- **Optional authentication and encryption**: shared-key handshake plus a ChaCha20-Poly1305 record layer, off by default and enforceable with `--require-secure`.

## Architecture: why it is fast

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

Reads go directly into the in-memory state machine. Writes pass through the single commit thread. **Group commit is the key merge point on the write path**: requests arriving in the same batch share one WAL fsync instead of paying disk latency independently. Checkpoint persists stable state to a snapshot; recovery replays the snapshot plus the WAL tail.

See [DESIGN.md](DESIGN.md) for the protocol, on-disk format, and semantic boundaries.

## Performance: same machine, same disk, three-way benchmark

The numbers below come from [DESIGN.md](DESIGN.md) §7.13 and [benches/results/final.tsv](benches/results/final.tsv). Higher `ops/s` is better; ratios are computed from throughput in the same row.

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

### Test conditions

- Collected on 2026-11-20 on one 128-core host and one `/dev/sdb1` XFS mechanical disk; client and server communicated over loopback.
- treedb `v0.3.6`, `workers=8`, `durability=group`.
- PostgreSQL `12.22` with `fsync=on` and `synchronous_commit=on`.
- SQLite `3.31.1` with `journal_mode=WAL` and `synchronous=FULL`.
- Three seconds per cell; thread count equals connection count; each connection used its own namespace with 500 preheated files; connection setup and warmup were excluded from the timed window.
- `pipeline=32` means one round trip with 32 requests on treedb, and one transaction containing 32 statements on PostgreSQL/SQLite. Both amortize fsync cost, but through different mechanisms.
- This table is not a same-core A/B. For the single-core, same-core comparison, see [benches/sc_ops.sh](benches/sc_ops.sh).

### How to read the numbers

- **treedb beat PostgreSQL in all 24 cells.** The smallest ratio is **1.45×** for `create` at 64/32; the largest is **76.83×** for `lookup` at 1/32.
- **SQLite is faster for single-connection `lookup`.** It is an in-process library with no TCP or cross-process protocol cost. That cell measures deployment shape, not raw engine speed.
- SQLite's low 64-connection write numbers primarily reflect its single-writer model, busy waiting, and per-sync concurrency ceiling. They should not be read as a general engine-speed conclusion.
- This is a single capture with order-of-magnitude significance, not ±5% precision. PostgreSQL's own run-to-run variation reached ±40%. The three-way treedb column was not rerun on `v0.10.0`, so these historical ratios are not a precision promise for the current release.

## Quick Start

Requirements: a Rust toolchain at 1.88 or newer (edition 2021). The default build does not need PostgreSQL or SQLite.

### 1. Install

```sh
git clone https://github.com/TechWander/treedb.git
cd treedb
cargo install --path . --locked
```

### 2. Start the server

```sh
treedb-server --dir ./treedb-data --listen 127.0.0.1:7777
```

The server binds to loopback by default and uses `durability=group`. The data directory is created if it does not exist.

### 3. Create your first table with the CLI

In another terminal:

```sh
treedb-cli --addr 127.0.0.1:7777 table create people name age
treedb-cli --addr 127.0.0.1:7777 row put people alice Alice 30
treedb-cli --addr 127.0.0.1:7777 row get people alice
treedb-cli --addr 127.0.0.1:7777 table list --rows
```

Or open the interactive shell:

```sh
treedb-cli --addr 127.0.0.1:7777 shell
```

### 4. Use the Rust client with the POSIX tree

Add this to `Cargo.toml`:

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

`Client::connect` performs protocol-version negotiation first. Use `Client::connect_auth` when authentication is enabled. See [src/net/client.rs](src/net/client.rs).

## Feature map

Protocol v9 exposes 46 ops and 25 replies, counted by the `OP_COUNT` / `REPLY_COUNT` constants.

| Area | Capabilities |
|---|---|
| POSIX metadata | views, directory trees, `lookup`, `create`, `mkdir`, `symlink`, hard links, `rename`, `unlink`, `readdir`, `ReadDirPlus`, inode locks, content-reference ledger |
| Generic tables | `TableDef` / `ColumnDef`, `RowPut` / `RowGet` / `RowList` / `RowRange` / `RowDelete`, unique indexes, conditional writes/CAS, atomic `Batch`, identical-value elimination |
| Persistence | CRC32 WAL, checkpoint, crash replay, `group` / `always` / `never` durability modes |
| Concurrency | single-process `epoll`, parallel read workers, single ordered commit thread, pipeline, group commit |
| Operations | `treedb-cli`, Prometheus metrics, read-only standby, online backup, offline dump/load, WAL archiving and PITR, snapshot migration |
| Security | optional shared-key authentication, optional ChaCha20-Poly1305 AEAD record layer, `--require-secure` |
| Client independence | custom binary protocol v9; Rust client and CLI included, other languages can implement the protocol |

## treedb vs PostgreSQL / SQLite

**Choose treedb** when the core workload is metadata: many small objects, frequent point lookups, directory walks, and large numbers of persistent connections — and an explicit op-level API is acceptable instead of SQL.

**Choose PostgreSQL** when you need SQL, JOINs, aggregation, ad-hoc queries, complex transactions, a mature ecosystem, or existing tooling. treedb does not try to cover those capabilities.

**Choose SQLite** when the application is single-process, embedded, and single-writer, with no need for a cross-process service. It is extremely fast for in-process lookups; concurrent writes and multi-process access require additional design.

treedb is not “another wheel.” Its value is making the connection model, protocol, and commit path of metadata workloads explicit, measurable, and deployable.

## Reproducing the benchmarks

Run every script from the repository root. The three-way script requires a private PostgreSQL 12 instance; the single-core script requires PostgreSQL 12 binaries and initializes `.pgref`. Do not point them at production.

### Three-way comparison

```sh
cargo build --release --features postgres-compat

# Private PostgreSQL 12 at 127.0.0.1:54391:
# fsync=on, synchronous_commit=on
# Requires psql and the sqlite3 CLI
SECS=5 \
OPS="lookup readdir create write" \
CONNS="1 8 64" \
PIPES="1 32" \
OUT=benches/results/my_three_way.tsv \
RAW=benches/results/my_three_way_raw.log \
bash benches/three_way.sh
```

The script is documented in [benches/three_way.sh](benches/three_way.sh). The table generator and validator is [benches/three_way_table.py](benches/three_way_table.py):

```sh
python3 benches/three_way_table.py --check
python3 benches/three_way_table.py --selftest
```

`--check` verifies that the committed `final.tsv` is consistent with the two raw captures. `--selftest` injects malformed data to prove the validator fails when it should.

### Single-core A/B and generic-table benchmarks

```sh
# treedb workers=1 and PostgreSQL pinned to the same core
PGPORT=54390 bash benches/sc_ops.sh 3 3 lookup readdir create write

# Nine generic-table paths; PostgreSQL is not required
SECS=5 CONNS=64 PIPE=32 REPS=3 bash benches/bench_rows.sh
```

More results live in [benches/results/](benches/results/). Mechanism-level analysis is in [DESIGN.md](DESIGN.md) §7.

## Current boundaries

treedb fails closed instead of silently degrading unsupported capabilities:

- **No SQL**: no JOINs, aggregation, sorting, or session-level `BEGIN/COMMIT`; `Op::Batch` is a request-level atomic batch.
- **No data plane**: clients store file bytes; the engine manages metadata and content references.
- **Authentication is not authorization**: shared keys and AEAD protect connection identity and transport confidentiality, but an authenticated connection still has access to all 46 ops. There is no per-op/per-view permission matrix, quota, or audit attribution.
- **No synchronous replication or automatic failover**: standbys are pull-based asynchronous read-only replicas; `--promote` is a manual offline step.
- **In-memory state**: single-instance write throughput is bounded by the single commit thread; further scaling requires application-level sharding.
- **Backup gaps remain**: full online/offline backup and PITR archiving are available; incremental backup, encrypted backup, and archive retention policies are not.

## Roadmap

Directional work, not a per-release commitment:

- Per-view/per-op authorization and multi-tenant controls.
- Incremental backup, encrypted backup, and archive retention policies.
- Operations UX: `stats --watch`, table-filtered dump, shell completion, and man pages.
- Routing, backup, and operations guidance for multi-instance sharding.

## Contributing

Issues and pull requests are welcome. Before submitting, please run at least:

```sh
cargo test --release                               # default: 332 passed / 0 failed / 4 ignored
cargo test --release --features postgres-compat        # 363 passed / 0 failed / 10 ignored
```

The default dependency gate is enforced by [tests/independence.rs](tests/independence.rs): the engine core should remain limited to `libc + thiserror` plus the standard library. Performance-related PRs should include test conditions, raw output, and reproduction commands. Do not mix machines, disks, or pipeline definitions in one table.

- Issues: [GitHub Issues](https://github.com/TechWander/treedb/issues)
- Mirror: [Gitee](https://gitee.com/techwanderer/treedb)

## License

[Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0); the full text is in the repository-root [`LICENSE`](LICENSE) file.
