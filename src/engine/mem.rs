//! 引擎内存状态机：全部元数据的唯一权威布局。
//!
//! **设计立场（诚实边界）**：v0.2 采用「全内存状态 + WAL 重放 + 快照
//! checkpoint」——这让它的数据结构直接是索引形状（BTreeMap），op 延迟
//! 不受页缓存/索引维护拖累，恢复靠 WAL 前缀。代价是活元数据总量受内存
//! 约束（单节点约 200 B，10 亿 inode ≈ 200 GB）；页式 B+tree 落盘列为
//! 阶段 2 的目标是把万级视图（10^7 级 inode）这一档先吃透。
//!
//! 三张核心索引，形状与关系库版的三张表一致：
//! - `nodes: (view, ino) → Node`            ← `node` 表主键
//! - `dentries: (view, parent) → { name → (ino, kind) }`
//!   ← `node(parent_id,name)` 唯一索引（内层 key 的字典序 = 同目录内 name 的
//!   字节序，readdir 顺序天然稳定；分两层是为了查找不用复制 name，见字段注释）
//! - `locks: (view, ino, owner) → LockRec`  ← `locks` 表
//!
//! `refs` 是跨视图共享的内容账本（对应那个独立的 refs schema）；
//! `tables`/`rows`/`row_index` 是通用表：列名与语义由客户端定，引擎不解释值。
//!
//! 这里曾经还有 `keys`/`audit`/`defs`/`placement` 四张历史遗留的控制面专用表，
//! 2026-11-23 按 DESIGN §11 第 10 条（M4）连同它们的 `Log` 变体、快照段与
//! `Op` 一起删除。删表把快照格式抬到 4（§6.5 的迁移链同步）。

use crate::engine::codec::{Rd, W};
use crate::engine::model::{
    DataRef, Ino, LockRec, Node, RefRec, RowRec, TableDef, ViewId, ViewMeta, MAX_TABLE_ITEMS, ROW_PK,
};
use crate::error::{Error, Result};
use std::collections::BTreeMap;
use std::ops::Bound;

/// 快照格式版本。布局变更必须 +1，`load` 拒绝不匹配的旧文件。
///
/// v1 → v2：`data_ref` 从 `u64` 改成不透明字节（格式定案，见
/// `model::DataRef`）。inode 行与 `refs` 账本行的字段宽度跟着变，旧快照不能被
/// 新代码重解 —— 不 +1 就会把旧文件的 8 字节整数当长度前缀读，CRC 保护不了
/// 已经存好的 payload 之外的东西，于是“静默解错”而不是“报错拒收”。
///
/// v2 → v3：尾部多出通用表三段（`tables` / `next_table_id` / `rows`）。同样是
/// “不升版本就会把零字节当长度读”那一类，旧快照必须被拒而不是被解错。
///
/// v3 → v4：删掉 `refs` 之后那四段（`keys` / `audit` + `next_audit_seq` /
/// `defs` / `placement`）—— 四张专用控制面表连同它们的 `Op`/`Log` 一起删了
/// （§11 第 10 条 M4）。这一次是「段被抽掉」而不是「尾部追加」：v3 的字节流
/// 在 v4 眼里会把 `keys` 计数当成 `tables` 计数读，所以必须 +1。
///
/// 两代升级的**可迁移性不一样**，这决定了工具能做多少事：v1 → v2 改的是既有
/// 字段的宽度，没有「读旧写新」的稳妥路子；v2 → v3 只在尾部加了三段；
/// v3 → v4 抽掉了四段且**不丢数据**（这四段在接入侧改用通用表之后一直为空）。
/// [`State::load_for_migration`] 与 `treedb-migrate`（§6.5）就建立在这个
/// 事实上：遇到非空的四段会拒，并指名先去旧版本把数据搬进通用表。
pub const SNAP_VERSION: u32 = 4;

/// 上一个会被迁移工具接受的快照版本。**只此一个**：认识两代之前的布局等于把
/// 「格式变更要 +1 并给出门」这条规矩变成「格式变更可以攒着」。
pub const SNAP_LEGACY_VERSION: u32 = 3;

/// 快照文件尾巴的两种形状，靠 magic 自描述（不占版本位，因而不用迁移）：
///
/// ```text
/// 新版 16 字节：crc32(正文 ‖ seq) u32 | seq u64 | SNAP_MAGIC u32
/// 旧版  8 字节：seq u64                                  （v0.3.6 及更早）
/// ```
///
/// crc 把 **seq 也算进去**：seq 决定重放从哪里开始，它被写坏（偏大）就会
/// 静默跳过一批记录 —— 那正是「看起来启动成功、实际丢了写」那种事故。
///
/// 旧尾巴没有校验和 —— 这正是补上它的原因：正文里一个比特翻转只要不越界，
/// 解码器就会把它当成合法的 ino / nlink / size 收下，然后把这份错状态当真。
/// 用 magic 而不是「版本位 +1」来区分，是为了让已有的 v3 目录不必迁移就能
/// 再开一次门：正文布局一个字节没变，变的只是它后面跟了几个字节。
pub const SNAP_MAGIC: u32 = 0x3153_4254; // "TBS1"
/// 带 crc 的尾巴长度。
pub const SNAP_TRAIL: usize = 16;
/// 旧尾巴长度：只有 seq，没有校验和。
pub const SNAP_TRAIL_LEGACY: usize = 8;

/// 快照尾巴的 crc32：覆盖「正文 ‖ seq」，不插分隔字节。
fn snapshot_crc(body: &[u8], seq: u64) -> u32 {
    let c = crate::engine::wal::crc32_update(0xFFFF_FFFF, body);
    !crate::engine::wal::crc32_update(c, &seq.to_le_bytes())
}

/// 已提交（WAL 已 durable）的一条状态变更。重放 = 从头到尾 `apply`，
/// 因此每条都必须是幂等的整行写入，不记 delta。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Log {
    PutView {
        name: Vec<u8>,
        meta: ViewMeta,
    },
    /// 视图整体下线：按 view id 级联清 nodes/dentries/locks。
    PurgeView {
        name: Vec<u8>,
        view: ViewId,
    },
    PutNode {
        view: ViewId,
        node: Node,
    },
    DelNode {
        view: ViewId,
        ino: Ino,
    },
    PutDentry {
        view: ViewId,
        parent: Ino,
        name: Vec<u8>,
        ino: Ino,
    },
    DelDentry {
        view: ViewId,
        parent: Ino,
        name: Vec<u8>,
    },
    PutLock {
        view: ViewId,
        ino: Ino,
        owner: Vec<u8>,
        rec: LockRec,
    },
    DelLock {
        view: ViewId,
        ino: Ino,
        owner: Vec<u8>,
    },
    PutRef {
        data_ref: DataRef,
        rec: RefRec,
    },
    DelRef {
        data_ref: DataRef,
    },
    /// 建一张通用表。`id` 由翻译层从 `next_table_id` 分配（与 view id 同构），
    /// 进日志是为了重放时行与表能对上同一个 id。
    PutTable {
        id: u32,
        def: TableDef,
    },
    DelTable {
        id: u32,
        name: Vec<u8>,
    },
    /// 整行覆盖写（幂等，重放不需要知道前值）。二级索引由本模块从
    /// `rows` + def 就地维护，不进日志字节。
    PutRow {
        table: u32,
        row: RowRec,
    },
    DelRow {
        table: u32,
        key: Vec<u8>,
    },
    /// 给表追加一列（§5.1 的 alter）：`def` 是**追加后的整张形状**。
    ///
    /// 记整张 def 而不是「只记新列」，是为了幂等：同一条日志重放两次，第二次
    /// 列数差为 0，只把形状对齐一次，不重复补行、不重复入索引。`apply` 按
    /// 「旧形状 → 新形状」的列数差把每一行补齐成空字节（空串本就是一个合法
    /// 列值），并把新加且带索引的列补进 `row_index`。
    ///
    /// 快照与 dump 里都没有它：两者存的是 def + 行本身，载入时 `index_row`
    /// 会按新 def 自然重建出新增列的索引项。
    AddColumn {
        id: u32,
        def: TableDef,
    },
    /// 清空一张表的所有行，名字、id 与形状都不动（[`crate::engine::model::Op::TableClear`]）。
    ///
    /// 一条日志替掉 N 条 `DelRow`，这就是它存在的全部理由：整表替换的瓶颈是
    /// **op 数**（每条都要占一条 WAL 记录），不是删得慢。只记一个表 id 因而重放
    /// 天然幂等 —— 两次 `rows.remove` 与一次没有区别，不需要前值。
    ///
    /// 不进快照也不进 dump：终态里没有「曾经有过又被清掉的行」可写。
    ClearTable {
        table: u32,
    },
    /// 删掉区间 `[lo, hi)` 内至多 `max` 行（[`crate::engine::model::Op::RowRangeDelete`]）。
    ///
    /// 记的是**区间而不是键清单**。能做这个替换的根据是写的全局单序（§4.2）：
    /// 一轮之内逐条 translate+apply，重放时这条日志左边的状态与当初翻译时看到
    /// 的完全是同一份，用同一个 `range_keys` 再算一次必然得到同一批键。反过来
    /// 把键清单写进日志，一次区间删的 WAL 字节数就正比于命中数 —— 省下的往返
    /// 又原样还回去了。
    ///
    /// `column` = [`ROW_PK`] 时区间落在主键上，否则落在该索引列的值上；`max = 0`
    /// = 不限。与 `ClearTable` 同理，不进快照与 dump。
    DelRange {
        table: u32,
        column: u32,
        lo: Vec<u8>,
        hi: Vec<u8>,
        max: u32,
    },
    /// 换表名（[`crate::engine::model::Op::TableRename`]）。
    ///
    /// 只记 `from`/`to`，**id 不动**：`rows` 与 `row_index` 都以 id 为键，所以改名
    /// 的开销与表大小无关。被替换掉的那张表（`to` 上原本挂着的）的 id 不进日志
    /// —— 与 `DelRange` 同一个理由，重放时从状态里现取，取到的就是当初那一个。
    ///
    /// 幂等判据是「`from` 这个名字现在确实指向 `id`」：重放第二次时它已经不指了
    /// （要么名字没了，要么换成了别的 id），于是第二次什么都不做。
    RenameTable {
        id: u32,
        from: Vec<u8>,
        to: Vec<u8>,
    },
    /// 一个原子批：内部逐条等价于把 `logs` 展开后依次 `apply`，但它自己
    /// **只占一条 WAL 记录**（一个 CRC）。[`crate::engine::model::Op::Batch`]
    /// 的「崩溃原子」就靠这一层 —— §6.2 的坏尾丢弃以记录为单位，一条记录
    /// 要么整条重放，要么整条丢。
    ///
    /// 不进快照也不进 dump：两者都是「把空状态重放成源状态的最小日志序列」，
    /// 容器不是最小形式。只有 `Op::Batch` 会产出它。
    Batch {
        logs: Vec<Log>,
    },
}

const LOG_PUT_VIEW: u8 = 1;
const LOG_PURGE_VIEW: u8 = 2;
const LOG_PUT_NODE: u8 = 3;
const LOG_DEL_NODE: u8 = 4;
const LOG_PUT_DENTRY: u8 = 5;
const LOG_DEL_DENTRY: u8 = 6;
const LOG_PUT_LOCK: u8 = 7;
const LOG_DEL_LOCK: u8 = 8;
const LOG_PUT_REF: u8 = 9;
const LOG_DEL_REF: u8 = 10;
// 11–18 曾属于四张专用控制面表（`PutKey`/`DelKey`/`PutAudit`/`TrimAudit`/
// `PutDef`/`DelDef`/`PutPlace`/`DelPlace`），2026-11-23 随表一并删除。
// tag 不回收：旧 WAL 里出现这几个 tag 会在 `Log::decode` 落到 `unknown log tag`。
const LOG_PUT_TABLE: u8 = 19;
const LOG_DEL_TABLE: u8 = 20;
const LOG_PUT_ROW: u8 = 21;
const LOG_DEL_ROW: u8 = 22;
const LOG_BATCH: u8 = 23;
const LOG_ADD_COLUMN: u8 = 24;
// 批量形状那三条：与 `Op` 侧的 0x007c–0x007e 同批追加（§4.1 判据，第六例）。
const LOG_CLEAR_TABLE: u8 = 25;
const LOG_DEL_RANGE: u8 = 26;
const LOG_RENAME_TABLE: u8 = 27;

/// 一条 [`Log::Batch`] 能装多少条子日志。
///
/// 与 `MAX_BATCH_OPS` 不是同一个数：那 64 条子 op 每一条都能产出好几条 `Log`
/// （create = inode + dentry + 父目录属性），所以这里给的是一个数量级更宽的界。
/// 它的作用只有两个：解码侧 `Vec::with_capacity` 的上限，以及嵌套递归的终止。
const MAX_BATCH_LOGS: usize = 4096;

impl Log {
    pub fn encode(&self, w: &mut W) {
        match self {
            Log::PutView { name, meta } => {
                w.u8(LOG_PUT_VIEW);
                w.bytes(name);
                meta.encode(w);
            }
            Log::PurgeView { name, view } => {
                w.u8(LOG_PURGE_VIEW);
                w.bytes(name);
                w.u32(*view);
            }
            Log::PutNode { view, node } => {
                w.u8(LOG_PUT_NODE);
                w.u32(*view);
                node.encode(w);
            }
            Log::DelNode { view, ino } => {
                w.u8(LOG_DEL_NODE);
                w.u32(*view);
                w.u64(*ino);
            }
            Log::PutDentry {
                view,
                parent,
                name,
                ino,
            } => {
                w.u8(LOG_PUT_DENTRY);
                w.u32(*view);
                w.u64(*parent);
                w.bytes(name);
                w.u64(*ino);
            }
            Log::DelDentry { view, parent, name } => {
                w.u8(LOG_DEL_DENTRY);
                w.u32(*view);
                w.u64(*parent);
                w.bytes(name);
            }
            Log::PutLock {
                view,
                ino,
                owner,
                rec,
            } => {
                w.u8(LOG_PUT_LOCK);
                w.u32(*view);
                w.u64(*ino);
                w.bytes(owner);
                rec.encode(w);
            }
            Log::DelLock { view, ino, owner } => {
                w.u8(LOG_DEL_LOCK);
                w.u32(*view);
                w.u64(*ino);
                w.bytes(owner);
            }
            Log::PutRef { data_ref, rec } => {
                w.u8(LOG_PUT_REF);
                w.bytes(data_ref);
                rec.encode(w);
            }
            Log::DelRef { data_ref } => {
                w.u8(LOG_DEL_REF);
                w.bytes(data_ref);
            }
            Log::PutTable { id, def } => {
                w.u8(LOG_PUT_TABLE);
                w.u32(*id);
                def.encode(w);
            }
            Log::DelTable { id, name } => {
                w.u8(LOG_DEL_TABLE);
                w.u32(*id);
                w.bytes(name);
            }
            Log::PutRow { table, row } => {
                w.u8(LOG_PUT_ROW);
                w.u32(*table);
                row.encode(w);
            }
            Log::DelRow { table, key } => {
                w.u8(LOG_DEL_ROW);
                w.u32(*table);
                w.bytes(key);
            }
            Log::AddColumn { id, def } => {
                w.u8(LOG_ADD_COLUMN);
                w.u32(*id);
                def.encode(w);
            }
            Log::ClearTable { table } => {
                w.u8(LOG_CLEAR_TABLE);
                w.u32(*table);
            }
            Log::DelRange {
                table,
                column,
                lo,
                hi,
                max,
            } => {
                w.u8(LOG_DEL_RANGE);
                w.u32(*table);
                w.u32(*column);
                w.bytes(lo);
                w.bytes(hi);
                w.u32(*max);
            }
            Log::RenameTable { id, from, to } => {
                w.u8(LOG_RENAME_TABLE);
                w.u32(*id);
                w.bytes(from);
                w.bytes(to);
            }
            Log::Batch { logs } => {
                w.u8(LOG_BATCH);
                w.u32(logs.len() as u32);
                for l in logs {
                    l.encode(w);
                }
            }
        }
    }

    pub fn decode(r: &mut Rd) -> Result<Log> {
        Self::decode_depth(r, 0)
    }

    /// `depth` = 已经套了几层 `Batch`。容器不许嵌套（与 `Op::Batch` 同一条
    /// 界）：解码递归没有上界的话，一条敌意 WAL 记录能让重放爆栈 —— 那是把
    /// 「日志坏了」升级成「服务起不来」。
    fn decode_depth(r: &mut Rd, depth: u8) -> Result<Log> {
        let t = r.u8()?;
        if depth > 0 && t == LOG_BATCH {
            return Err(Error::Codec("nested batch log is not allowed".into()));
        }
        let log = match t {
            LOG_PUT_VIEW => Log::PutView {
                name: r.bytes()?,
                meta: ViewMeta::decode(r)?,
            },
            LOG_PURGE_VIEW => Log::PurgeView {
                name: r.bytes()?,
                view: r.u32()?,
            },
            LOG_PUT_NODE => Log::PutNode {
                view: r.u32()?,
                node: Node::decode(r)?,
            },
            LOG_DEL_NODE => Log::DelNode {
                view: r.u32()?,
                ino: r.u64()?,
            },
            LOG_PUT_DENTRY => Log::PutDentry {
                view: r.u32()?,
                parent: r.u64()?,
                name: r.bytes()?,
                ino: r.u64()?,
            },
            LOG_DEL_DENTRY => Log::DelDentry {
                view: r.u32()?,
                parent: r.u64()?,
                name: r.bytes()?,
            },
            LOG_PUT_LOCK => Log::PutLock {
                view: r.u32()?,
                ino: r.u64()?,
                owner: r.bytes()?,
                rec: LockRec::decode(r)?,
            },
            LOG_DEL_LOCK => Log::DelLock {
                view: r.u32()?,
                ino: r.u64()?,
                owner: r.bytes()?,
            },
            LOG_PUT_REF => Log::PutRef {
                data_ref: r.bytes()?,
                rec: RefRec::decode(r)?,
            },
            LOG_DEL_REF => Log::DelRef { data_ref: r.bytes()? },
            LOG_PUT_TABLE => Log::PutTable {
                id: r.u32()?,
                def: TableDef::decode(r)?,
            },
            LOG_DEL_TABLE => Log::DelTable {
                id: r.u32()?,
                name: r.bytes()?,
            },
            LOG_PUT_ROW => Log::PutRow {
                table: r.u32()?,
                row: RowRec::decode(r)?,
            },
            LOG_DEL_ROW => Log::DelRow {
                table: r.u32()?,
                key: r.bytes()?,
            },
            LOG_ADD_COLUMN => Log::AddColumn {
                id: r.u32()?,
                def: TableDef::decode(r)?,
            },
            LOG_CLEAR_TABLE => Log::ClearTable { table: r.u32()? },
            LOG_DEL_RANGE => Log::DelRange {
                table: r.u32()?,
                column: r.u32()?,
                lo: r.bytes()?,
                hi: r.bytes()?,
                max: r.u32()?,
            },
            LOG_RENAME_TABLE => Log::RenameTable {
                id: r.u32()?,
                from: r.bytes()?,
                to: r.bytes()?,
            },
            LOG_BATCH => {
                let n = r.u32()? as usize;
                if n > MAX_BATCH_LOGS {
                    return Err(Error::Codec(format!(
                        "batch log carries {n} entries, over MAX_BATCH_LOGS={MAX_BATCH_LOGS}"
                    )));
                }
                let mut logs = Vec::with_capacity(n);
                for _ in 0..n {
                    logs.push(Self::decode_depth(r, depth + 1)?);
                }
                Log::Batch { logs }
            }
            x => return Err(Error::Codec(format!("unknown log tag {x}"))),
        };
        Ok(log)
    }
}

/// 一张通用表在状态里的落地：引擎分配的 id + 客户端给的 def。
///
/// id 不放进 [`TableDef`]：def 是客户端写的东西（也是应答的一部分），
/// 给它加一个引擎才关心的字段等于把内部编号透到接口上。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMeta {
    pub id: u32,
    pub def: TableDef,
}

/// `dentries` 内层 value。
///
/// `kind` 是从 `nodes` **冗余**过来的：readdir 一页 100 条，若每条回一次 inode 表，
/// 32k 目录规模下就是 100 次 BTreeMap 下钻、几乎全是 cache miss —— `treedb-micro`
/// 量到这一步占掉一页计算成本的九成（9.8 µs/页）。inode 的 kind 终身不变，冗余
/// 不会失真；它也不进 WAL 与快照字节（两处都能就地推出），故格式与版本都没动。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dent {
    pub ino: Ino,
    /// `Kind::code()`；`DENT_KIND_UNKNOWN` 表示写这条 dentry 时 inode 还没落地。
    pub kind: u8,
}

/// `Dent::kind` 的「不知道」哨兵。真实 kind 只有 0/1/2（见 `model::Kind::code`），
/// 故 `u8::MAX` 可安全占用；命中它说明日志顺序异常，读侧回表兜底。
pub const DENT_KIND_UNKNOWN: u8 = u8::MAX;

/// 引擎全量状态。单写者事件循环独占，无锁。
///
/// `PartialEq` 是给崩溃恢复测试用的：`snapshot + WAL 重放` 后的状态必须与
/// 崩溃前的内存状态逐字节相等，任何不等都是恢复路径的 bug。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct State {
    pub views: BTreeMap<Vec<u8>, ViewMeta>,
    /// 视图 id → 名字。目录树 op 只带 id，正向表反查要扫全表，
    /// 万级视图下每条 op 扫一次不可接受，故与 `views` 同批维护。
    pub view_by_id: BTreeMap<ViewId, Vec<u8>>,
    /// 下一个可分配的 view id。
    pub next_view_id: ViewId,
    pub nodes: BTreeMap<(ViewId, Ino), Node>,
    /// 目录项两层表：外层按 `(view, parent)` 定位目录，内层按 name 字节序。
    ///
    /// 为什么不分层成一个 `(ViewId, Ino, Vec<u8>)` 扁平 key：`BTreeMap::get` 按
    /// key 的 `Ord` 逐字段比，含 `Vec<u8>` 的元组没法用 `&[u8]` 借位查（`Borrow`
    /// 只能整体换一次），于是每次 lookup 都要先 `name.clone()` 一个 `Vec`。分两层
    /// 后 `Vec<u8>: Borrow<[u8]>` 在内层这一维成立，查找与删除全程零分配。
    /// 遍历顺序不变（外层 `(view, parent)` 升序 + 内层 name 升序 = 原三元组字典序），
    /// 所以快照字节序列也与改造前逐字节一致。
    pub dentries: BTreeMap<(ViewId, Ino), BTreeMap<Vec<u8>, Dent>>,
    pub locks: BTreeMap<(ViewId, Ino, Vec<u8>), LockRec>,
    pub refs: BTreeMap<DataRef, RefRec>,
    /// 通用表（§11 T2）：名字 → id/def。与 `views`/`view_by_id` 同构，
    /// 因为同样的理由：行与索引只带 id，反查名字不能扫全表。
    pub tables: BTreeMap<Vec<u8>, TableMeta>,
    pub table_by_id: BTreeMap<u32, Vec<u8>>,
    /// 下一个可分配的 table id（从 0 起，与 view id 同一套路）。
    pub next_table_id: u32,
    /// 表 id → (主键 → 行)。分两层同样是为了拿 `&[u8]` 借位查不复制主键
    /// （与 [`State::dentries`] 同一个理由）。
    pub rows: BTreeMap<u32, BTreeMap<Vec<u8>, RowRec>>,
    /// 二级索引：`(表, 列, 值, 主键)` 一张扁平表，值占位。
    ///
    /// 为什么不分层：等值列举要的就是「(表,列,值) 前缀下按主键有序的一段」，
    /// 一层 `range` 直接命中；唯一性检查是同一段的非空判定，不需要另一份结构。
    /// 它**不进 WAL 也不进快照** —— 完全由 `rows` + def 推出，与 [`Dent::kind`]
    /// 同一个取舍（冗余可推字段不动磁盘格式）。
    pub row_index: BTreeMap<(u32, u32, Vec<u8>, Vec<u8>), ()>,
}

impl State {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, log: &Log) {
        match log {
            // 容器只是把「一条记录」与「多条变更」分开，语义上完全等于逐条 apply。
            // 幂等性跟着子日志走：重放同一条容器两次与重放子日志两次同一个结果。
            Log::Batch { logs } => {
                for l in logs {
                    self.apply(l);
                }
            }
            Log::PutView { name, meta } => {
                self.view_by_id.insert(meta.id, name.clone());
                if meta.id >= self.next_view_id {
                    self.next_view_id = meta.id + 1;
                }
                self.views.insert(name.clone(), meta.clone());
            }
            Log::PurgeView { name, view } => {
                self.views.remove(name);
                self.purge_view(*view);
            }
            Log::PutNode { view, node } => {
                self.nodes.insert((*view, node.ino), node.clone());
            }
            Log::DelNode { view, ino } => {
                self.nodes.remove(&(*view, *ino));
            }
            Log::PutDentry {
                view,
                parent,
                name,
                ino,
            } => {
                let kind = self.node_kind(*view, *ino);
                self.dentries
                    .entry((*view, *parent))
                    .or_default()
                    .insert(name.clone(), Dent { ino: *ino, kind });
            }
            Log::DelDentry { view, parent, name } => {
                let empty = match self.dentries.get_mut(&(*view, *parent)) {
                    Some(m) => {
                        m.remove(name);
                        m.is_empty()
                    }
                    None => false,
                };
                // 空内层表必须收掉：否则 `dentries.len()` 混进越来越多零条目录项的
                // 目录，而它同时是 stats 与快照里的 dentry 计数依据。
                if empty {
                    self.dentries.remove(&(*view, *parent));
                }
            }
            Log::PutLock {
                view,
                ino,
                owner,
                rec,
            } => {
                self.locks.insert((*view, *ino, owner.clone()), rec.clone());
            }
            Log::DelLock { view, ino, owner } => {
                self.locks.remove(&(*view, *ino, owner.clone()));
            }
            Log::PutRef { data_ref, rec } => {
                if rec.count == 0 {
                    self.refs.remove(data_ref);
                } else {
                    self.refs.insert(data_ref.clone(), *rec);
                }
            }
            Log::DelRef { data_ref } => {
                self.refs.remove(data_ref);
            }
            Log::PutTable { id, def } => {
                self.table_by_id.insert(*id, def.name.clone());
                if *id >= self.next_table_id {
                    self.next_table_id = id + 1;
                }
                self.tables.insert(
                    def.name.clone(),
                    TableMeta {
                        id: *id,
                        def: def.clone(),
                    },
                );
            }
            Log::DelTable { id, name } => {
                // 级联：行与索引都跟着走。`indexed_cols` 必须在表名映射还在
                // 的时候取（先摘后就拿不到 def，索引项会永久泄漏）。
                let cols = self.indexed_cols(*id);
                self.tables.remove(name);
                self.table_by_id.remove(id);
                if let Some(m) = self.rows.remove(id) {
                    for row in m.values() {
                        self.unindex_row(*id, row, &cols);
                    }
                }
            }
            Log::PutRow { table, row } => {
                let cols = self.indexed_cols(*table);
                let old = self
                    .rows
                    .get(table)
                    .and_then(|m| m.get(&row.key))
                    .cloned();
                if let Some(old) = old {
                    self.unindex_row(*table, &old, &cols);
                }
                self.rows
                    .entry(*table)
                    .or_default()
                    .insert(row.key.clone(), row.clone());
                self.index_row(*table, row, &cols);
            }
            Log::DelRow { table, key } => {
                let old = self
                    .rows
                    .get(table)
                    .and_then(|m| m.get(key))
                    .cloned();
                let Some(old) = old else { return };
                let cols = self.indexed_cols(*table);
                self.unindex_row(*table, &old, &cols);
                if let Some(m) = self.rows.get_mut(table) {
                    m.remove(key);
                }
                // 空内层表不留，与 `dentries` 同规矩（否则 `rows.len()` 会谎报表数）。
                if self.rows.get(table).map(|m| m.is_empty()).unwrap_or(false) {
                    self.rows.remove(table);
                }
            }
            Log::AddColumn { id, def } => {
                // 表名以 `table_by_id` 为准：日志里的 def 是翻译层从旧 def 复制
                // 出来的，名字本该一致；这里不信它，也就不会把一条坏日志变成改名。
                let Some(name) = self.table_by_id.get(id).cloned() else {
                    return;
                };
                let Some(meta) = self.tables.get(name.as_slice()) else {
                    return;
                };
                let old_n = meta.def.columns.len();
                let new_n = def.columns.len();
                let mut new_def = def.clone();
                new_def.name = name.clone();
                self.tables.insert(
                    name,
                    TableMeta {
                        id: *id,
                        def: new_def,
                    },
                );
                if new_n <= old_n {
                    return; // 幂等重放：行已经是这个宽度
                }
                let added: Vec<u32> = (old_n as u32..new_n as u32)
                    .filter(|c| def.columns[*c as usize].indexed())
                    .collect();
                if let Some(m) = self.rows.get_mut(id) {
                    for row in m.values_mut() {
                        row.cols.resize(new_n, Vec::new());
                        for &c in &added {
                            self.row_index
                                .insert((*id, c, row.cols[c as usize].clone(), row.key.clone()), ());
                        }
                    }
                }
            }
            Log::ClearTable { table } => {
                // 先把索引列清单取出来再拆表：表名映射还在的时候才拿得到 def。
                let cols = self.indexed_cols(*table);
                if let Some(m) = self.rows.remove(table) {
                    for row in m.values() {
                        self.unindex_row(*table, row, &cols);
                    }
                }
            }
            Log::DelRange {
                table,
                column,
                lo,
                hi,
                max,
            } => {
                // 重新算一遍区间（与翻译层同一个 `range_keys`、同一份状态），然后
                // 逐个摘索引。先摘到本地再统一 unindex：`rows` 的可变借位与
                // `unindex_row(&mut self)` 不能同时存在，而克隆的只是行、不是整表。
                let keys = self.range_keys(*table, *column, lo, hi, *max as usize);
                if keys.is_empty() {
                    return;
                }
                let cols = self.indexed_cols(*table);
                let mut dead: Vec<RowRec> = Vec::with_capacity(keys.len());
                if let Some(m) = self.rows.get_mut(table) {
                    for k in &keys {
                        if let Some(row) = m.remove(k.as_slice()) {
                            dead.push(row);
                        }
                    }
                }
                for row in &dead {
                    self.unindex_row(*table, row, &cols);
                }
                // 空内层表不留，与 `DelRow` 同规矩（否则 `rows.len()` 会谎报表数）。
                if self.rows.get(table).map(|m| m.is_empty()).unwrap_or(false) {
                    self.rows.remove(table);
                }
            }
            Log::RenameTable { id, from, to } => {
                // 幂等闸门：只有「from 仍指向这张表」才动作。重放第二次时 from
                // 已经不在表名表里，于是「改过两次」与「只改过一次」无法区分。
                let Some(meta) = self.tables.get(from.as_slice()) else {
                    return;
                };
                if meta.id != *id {
                    return;
                }
                // 默认替换：to 上原本挂着的那张表连同它的行一起走，与 `DelTable`
                // 同一个级联 —— 不拆干净的话它的行与索引项会永久留在状态里、
                // 再没有任何名字能指向它（统计与快照都会跟着多报）。
                let gone = match self.tables.get(to.as_slice()) {
                    Some(m) if m.id != *id => Some(m.id),
                    _ => None,
                };
                let mut def = meta.def.clone();
                def.name = to.clone();
                if let Some(oid) = gone {
                    let cols = self.indexed_cols(oid);
                    self.tables.remove(to.as_slice());
                    self.table_by_id.remove(&oid);
                    if let Some(rows) = self.rows.remove(&oid) {
                        for row in rows.values() {
                            self.unindex_row(oid, row, &cols);
                        }
                    }
                }
                self.tables.remove(from.as_slice());
                self.tables.insert(to.clone(), TableMeta { id: *id, def });
                self.table_by_id.insert(*id, to.clone());
            }
        }
    }

    fn purge_view(&mut self, view: ViewId) {
        let dead_nodes: Vec<(u32, u64)> = self
            .nodes
            .range((view, u64::MIN)..=(view, u64::MAX))
            .map(|(k, _)| *k)
            .collect();
        for k in dead_nodes {
            self.nodes.remove(&k);
        }
        // dentries 外层 key 就是 `(view, parent)`，前缀扫直接命中，不用再把
        // 每条 key 克隆出来（旧写法在十万条目录项的视图上要拷十万个 Vec）。
        let dead_dirs: Vec<u64> = self
            .dentries
            .range((view, u64::MIN)..=(view, u64::MAX))
            .map(|(k, _)| k.1)
            .collect();
        for p in dead_dirs {
            self.dentries.remove(&(view, p));
        }
        let dead_locks: Vec<(u32, u64, Vec<u8>)> = self
            .locks
            .range((Bound::Included((view, u64::MIN, Vec::new())), Bound::Unbounded))
            .take_while(move |(k, _)| k.0 == view)
            .map(|(k, _)| k.clone())
            .collect();
        for k in dead_locks {
            self.locks.remove(&k);
        }
        self.view_by_id.remove(&view);
    }

    /// 某表需要维护二级索引的列序号（按 def 顺序）。表已被删则空。
    pub fn indexed_cols(&self, tid: u32) -> Vec<u32> {
        let Some(name) = self.table_by_id.get(&tid) else {
            return Vec::new();
        };
        let Some(t) = self.tables.get(name.as_slice()) else {
            return Vec::new();
        };
        t.def
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.indexed())
            .map(|(i, _)| i as u32)
            .collect()
    }

    fn index_row(&mut self, tid: u32, row: &RowRec, cols: &[u32]) {
        for &c in cols {
            // 列数比 def 少时该列不入索：写入侧本应在翻译层就拒掉 EINVAL，
            // 这里的处理只是不让重放 panic。
            if let Some(v) = row.cols.get(c as usize) {
                self.row_index
                    .insert((tid, c, v.clone(), row.key.clone()), ());
            }
        }
    }

    fn unindex_row(&mut self, tid: u32, row: &RowRec, cols: &[u32]) {
        for &c in cols {
            if let Some(v) = row.cols.get(c as usize) {
                self.row_index.remove(&(tid, c, v.clone(), row.key.clone()));
            }
        }
    }

    /// `(表, 列, 值)` 前缀下的全部主键，按主键序。唯一性检查就是它的非空判定。
    pub fn index_keys(&self, tid: u32, col: u32, value: &[u8]) -> Vec<Vec<u8>> {
        self.row_index
            .range((
                Bound::Included((tid, col, value.to_vec(), Vec::new())),
                Bound::Unbounded,
            ))
            .take_while(|(k, _)| k.0 == tid && k.1 == col && k.2 == value)
            .map(|(k, _)| k.3.clone())
            .collect()
    }

    /// 某表的主键升序页：`after` 之后的至多 `limit` 行，并说清到底没。
    ///
    /// `after` 是「上一页最后一行的主键」（不含本身），空 = 从头。与
    /// [`read_dir`](Self::read_dir) 同一个游标语义，也与主键不得为空那条校验
    /// 相配 —— 否则「从头」与「从空键起」两种意思会撞在一个写法上。
    pub fn row_page(&self, tid: u32, after: &[u8], limit: usize) -> (Vec<RowRec>, bool) {
        let Some(m) = self.rows.get(&tid) else {
            return (Vec::new(), true);
        };
        let lo = if after.is_empty() {
            Bound::Included(after)
        } else {
            Bound::Excluded(after)
        };
        let mut it = m.range::<[u8], _>((lo, Bound::Unbounded));
        let rows: Vec<RowRec> = it.by_ref().take(limit).map(|(_, r)| r.clone()).collect();
        let end = it.next().is_none();
        (rows, end)
    }

    /// 按索引列等值取一页。游标语义与 [`row_page`](Self::row_page) 一致（同一列、
    /// 同一个值内按主键继续）。
    pub fn index_page(
        &self,
        tid: u32,
        col: u32,
        value: &[u8],
        after: &[u8],
        limit: usize,
    ) -> (Vec<RowRec>, bool) {
        let lo = (tid, col, value.to_vec(), after.to_vec());
        let mut it = self
            .row_index
            .range((Bound::Excluded(lo), Bound::Unbounded))
            .take_while(move |(k, _)| k.0 == tid && k.1 == col && k.2 == *value)
            .filter_map(move |(k, _)| self.rows.get(&tid).and_then(|m| m.get(&k.3)).cloned());
        let rows: Vec<RowRec> = it.by_ref().take(limit).collect();
        let end = it.next().is_none();
        (rows, end)
    }

    /// 主键区间 `[lo, hi)` 的一页：`after` 之后的至多 `limit` 行，并说清到底没。
    ///
    /// `lo` / `hi` 空 = 该侧无界（主键不得为空，所以「空」只能是无界这一个意思）。
    /// `lo > hi` 是空区间而不是错误 —— 但 `BTreeMap::range` 在 `start > end` 时
    /// **panic**，所以得先在这里挡掉，不能让调用方替它记着这条。
    pub fn row_range(
        &self,
        tid: u32,
        lo: &[u8],
        hi: &[u8],
        after: &[u8],
        limit: usize,
    ) -> (Vec<RowRec>, bool) {
        let Some(m) = self.rows.get(&tid) else {
            return (Vec::new(), true);
        };
        if !lo.is_empty() && !hi.is_empty() && lo > hi {
            return (Vec::new(), true);
        }
        // 游标越过上界也落在这里：`after > hi` 时下界与上界反了，而 `after == hi`
        // 时两端都是 `Excluded` —— 这两种都在 `BTreeMap::range` 的 panic 条件里。
        if !after.is_empty() && !hi.is_empty() && after >= hi {
            return (Vec::new(), true);
        }
        // 下界取 max(lo, after)：有游标就从它之后接，但绝不能跑到 `lo` 前面去。
        let lower = if !after.is_empty() && (lo.is_empty() || after >= lo) {
            Bound::Excluded(after)
        } else if lo.is_empty() {
            Bound::Unbounded
        } else {
            Bound::Included(lo)
        };
        let upper = if hi.is_empty() {
            Bound::Unbounded
        } else {
            Bound::Excluded(hi)
        };
        let mut it = m.range::<[u8], _>((lower, upper));
        let rows: Vec<RowRec> = it.by_ref().take(limit).map(|(_, r)| r.clone()).collect();
        let end = it.next().is_none();
        (rows, end)
    }

    /// 索引列值区间 `[lo, hi)` 的一页；同一个值内按主键序。
    ///
    /// 游标是 `(after_val, after_key)` 一对：一个值可能跨页，只拿主键回不到
    /// 「这一页停在哪一段」。`None` = 从区间头开始。
    pub fn index_range(
        &self,
        tid: u32,
        col: u32,
        lo: &[u8],
        hi: &[u8],
        after: Option<(&[u8], &[u8])>,
        limit: usize,
    ) -> (Vec<RowRec>, bool) {
        // 起点 = max(lo, 游标)：给了游标就是「不含」，否则是「含 lo」。
        let (sv, sk, excl) = match after {
            Some((v, k)) if lo.is_empty() || (v, k) > (lo, &b""[..]) => (v, k, true),
            _ => (lo, &b""[..], false),
        };
        let lower = if excl {
            Bound::Excluded((tid, col, sv.to_vec(), sk.to_vec()))
        } else {
            Bound::Included((tid, col, sv.to_vec(), Vec::new()))
        };
        let hi_v = hi.to_vec();
        let mut it = self
            .row_index
            .range((lower, Bound::Unbounded))
            // 上界只能靠 `take_while`：键是 `(表, 列, 值, 主键)`，而
            // `(tid, col, hi, "")` 只是「值为 hi 的最小键」—— 同值的其它行排在它
            // 之后，用 `Excluded` 一个也挡不住。值为 `hi` 的那一段必须整段排除。
            .take_while(move |(k, _)| {
                k.0 == tid && k.1 == col && (hi_v.is_empty() || k.2 < hi_v)
            })
            .filter_map(|(k, _)| self.rows.get(&tid).and_then(|m| m.get(&k.3)).cloned());
        let rows: Vec<RowRec> = it.by_ref().take(limit).collect();
        let end = it.next().is_none();
        (rows, end)
    }

    /// 区间 `[lo, hi)` 内至多 `max` 行的**主键**（`max = 0` 不限）。
    ///
    /// 只给批量删用。它跟 [`row_range`](Self::row_range) /
    /// [`index_range`](Self::index_range) 共享同一套边界规矩（空 = 该侧无界；
    /// `lo > hi` 是空区间而不是错误，而 `BTreeMap::range` 在 `start > end` 时
    /// **panic**，所以必须在这儿挡掉；上界只能靠 `take_while`，理由见
    /// `index_range`），差别是它不克隆整行：十万行的区间删若按 `RowRec` 取回就是
    /// 十万次、每行若干个 `Vec` 的分配，而删除只需要知道键。
    ///
    /// 表不存在、`column` 不是 `ROW_PK` 且无索引 → 空。翻译层已经拦过一遍，
    /// 这里只是不让一条坏日志把重放变成 panic。
    pub fn range_keys(&self, tid: u32, column: u32, lo: &[u8], hi: &[u8], max: usize) -> Vec<Vec<u8>> {
        if !lo.is_empty() && !hi.is_empty() && lo > hi {
            return Vec::new();
        }
        let cap = if max == 0 { MAX_TABLE_ITEMS } else { max };
        if column == ROW_PK {
            let Some(m) = self.rows.get(&tid) else {
                return Vec::new();
            };
            let lower = if lo.is_empty() {
                Bound::Unbounded
            } else {
                Bound::Included(lo)
            };
            let upper = if hi.is_empty() {
                Bound::Unbounded
            } else {
                Bound::Excluded(hi)
            };
            m.range::<[u8], _>((lower, upper))
                .take(cap)
                .map(|(k, _)| k.clone())
                .collect()
        } else {
            let hi_v = hi.to_vec();
            let lo_v = lo.to_vec();
            let lower = Bound::Included((tid, column, lo_v, Vec::new()));
            self.row_index
                .range((lower, Bound::Unbounded))
                .take_while(move |(k, _)| {
                    k.0 == tid && k.1 == column && (hi_v.is_empty() || k.2 < hi_v)
                })
                .take(cap)
                .map(|(k, _)| k.3.clone())
                .collect()
        }
    }

    /// 只数不取：区间 `[lo, hi)` 内落在多少行（`max = 0` 不限）。
    ///
    /// 与 [`range_keys`](Self::range_keys) 同一套边界规矩，存在的唯一理由是它不
    /// 克隆键：翻译层只要给得出 `Reply::Count` 那个确切的数，不需要知道是哪几行
    /// —— 而一次十万行的区间删，把键拷出来再丢掉就是白付十万次分配。
    pub fn range_count(&self, tid: u32, column: u32, lo: &[u8], hi: &[u8], max: usize) -> usize {
        if !lo.is_empty() && !hi.is_empty() && lo > hi {
            return 0;
        }
        let cap = if max == 0 { MAX_TABLE_ITEMS } else { max };
        if column == ROW_PK {
            let Some(m) = self.rows.get(&tid) else {
                return 0;
            };
            let lower = if lo.is_empty() {
                Bound::Unbounded
            } else {
                Bound::Included(lo)
            };
            let upper = if hi.is_empty() {
                Bound::Unbounded
            } else {
                Bound::Excluded(hi)
            };
            m.range::<[u8], _>((lower, upper)).take(cap).count()
        } else {
            let hi_v = hi.to_vec();
            self.row_index
                .range((Bound::Included((tid, column, lo.to_vec(), Vec::new())), Bound::Unbounded))
                .take_while(move |(k, _)| {
                    k.0 == tid && k.1 == column && (hi_v.is_empty() || k.2 < hi_v)
                })
                .take(cap)
                .count()
        }
    }

    /// `(view, parent, *)` 区间内、`after` 之后的至多 `limit` 条 dentry。
    /// 内层 key 的字节序即 name 的字节序。`after` 为空 = 从头开始。
    pub fn read_dir(&self, view: ViewId, parent: Ino, after: &[u8], limit: usize) -> Vec<(Vec<u8>, Ino)> {
        let Some(m) = self.dentries.get(&(view, parent)) else {
            return Vec::new();
        };
        // after 是「上一页最后一个名字」，用 Excluded 跳过它本身。
        let lo = if after.is_empty() {
            Bound::Included(after)
        } else {
            Bound::Excluded(after)
        };
        m.range::<[u8], _>((lo, Bound::Unbounded))
            .take(limit)
            .map(|(n, d)| (n.clone(), d.ino))
            .collect()
    }

    /// 某目录是否为空（readdir 不含 `.`/`..`，故只看子 dentry）。
    pub fn dir_empty(&self, view: ViewId, parent: Ino) -> bool {
        self.dentries
            .get(&(view, parent))
            .map_or(true, |m| m.is_empty())
    }

    /// 零分配 dentry 查找：内层 `BTreeMap<Vec<u8>, _>` 可以拿 `&[u8]` 借位查。
    #[inline]
    pub fn dentry(&self, view: ViewId, parent: Ino, name: &[u8]) -> Option<Dent> {
        self.dentries
            .get(&(view, parent))
            .and_then(|m| m.get(name))
            .copied()
    }

    /// 某 inode 的 kind 码，没有则 [`DENT_KIND_UNKNOWN`]。
    #[inline]
    fn node_kind(&self, view: ViewId, ino: Ino) -> u8 {
        self.nodes
            .get(&(view, ino))
            .map(|n| n.kind.code())
            .unwrap_or(DENT_KIND_UNKNOWN)
    }

    /// dentry 总条数。**O(目录数)**，只能用在诊断与 checkpoint 路径上，
    /// 不要放进事件循环的每轮。注意 `dentries.len()` 是**有子项的目录数**，
    /// 不是条数。
    pub fn dentry_count(&self) -> usize {
        self.dentries.values().map(|m| m.len()).sum()
    }

    pub fn live_view_count(&self) -> usize {
        self.views.len()
    }

    /// 通用表的总行数（`rows.len()` 是表数，不是行数）。
    pub fn row_count(&self) -> usize {
        self.rows.values().map(|m| m.len()).sum()
    }

    // ---- 快照 ----

    pub fn save(&self, w: &mut W) {
        self.save_versioned(w, SNAP_VERSION);
    }

    /// 写「正文 + 尾巴」，即一个完整的 `state.snap` 文件。
    ///
    /// 尾巴里的 seq 必须由调用方从 WAL 的 durable 水位取（[`Engine::checkpoint`]
    /// 用的是 `wal.durable_seq()`），本函数只负责把它连同正文的 crc 一起编进去：
    /// 自己发明一个水位，下次启动按它跳记录就是丢写。
    pub fn save_with_trailer(&self, w: &mut W, seq: u64) {
        self.save(w);
        let mut buf = std::mem::take(&mut w.0);
        let crc = snapshot_crc(&buf, seq);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(&seq.to_le_bytes());
        buf.extend_from_slice(&SNAP_MAGIC.to_le_bytes());
        w.0 = buf;
    }

    /// 把整份快照文件切成「正文 + 水位」，新版尾巴顺带验 crc32。
    ///
    /// 两代尾巴都认：8 字节的没有校验和，只能照收（它写的时候还没有 crc）；
    /// 16 字节的先验 crc 再交正文 —— 校验不过就到此为止，绝不让解码器去
    /// 解释一份已知是坏的字节。magic 被写坏的情形会退化成「旧尾巴」解释，
    /// 于是正文末尾多出 8 字节，由 `State::load` 的「正文必须刚好吃完」拒掉。
    pub fn snapshot_split(raw: &[u8]) -> Result<(&[u8], u64)> {
        if raw.len() < SNAP_TRAIL_LEGACY {
            return Err(Error::Codec(format!(
                "snapshot is {} bytes, shorter than its {SNAP_TRAIL_LEGACY}-byte seq trailer",
                raw.len()
            )));
        }
        let at = raw.len() - SNAP_TRAIL_LEGACY;
        let seq = u64::from_le_bytes(raw[at..].try_into().unwrap());
        if raw.len() >= SNAP_TRAIL {
            let at = raw.len() - SNAP_TRAIL;
            let crc = u32::from_le_bytes(raw[at..at + 4].try_into().unwrap());
            let magic = u32::from_le_bytes(raw[at + 12..at + 16].try_into().unwrap());
            if magic == SNAP_MAGIC {
                let body = &raw[..at];
                let seq = u64::from_le_bytes(raw[at + 4..at + 12].try_into().unwrap());
                let want = snapshot_crc(body, seq);
                if crc != want {
                    return Err(Error::Codec(format!(
                        "snapshot body/trailer fails its crc32: stored {crc:#010x}, computed \
                         {want:#010x} over {} body bytes at seq {seq}",
                        body.len()
                    )));
                }
                return Ok((body, seq));
            }
        }
        Ok((&raw[..at], seq))
    }

    /// 按上一代（v3）布局写快照：版本位写 [`SNAP_LEGACY_VERSION`]，`refs`
    /// 之后多写四个空的遗留段（`keys`/`audit`+`next_audit_seq`/`defs`/`placement`）。
    ///
    /// 它存在的唯一理由是**让测试能造出真 v3 文件**（`tests/migrate.rs` 与下面
    /// 的往返用例）。产品路径永远走 [`State::save`]：旧文件是历史版本写出来的，
    /// 本仓不该假装替它写。四段只能写 0：v4 的 `State` 里已经没有那四张表，
    /// 写非零计数就说出不存在的数据。
    pub fn save_v3(&self, w: &mut W) {
        self.save_versioned(w, SNAP_LEGACY_VERSION);
    }

    fn save_versioned(&self, w: &mut W, ver: u32) {
        w.u32(ver);
        w.u32(self.views.len() as u32);
        for (name, meta) in &self.views {
            w.bytes(name);
            meta.encode(w);
        }
        w.u32(self.next_view_id);
        w.u32(self.nodes.len() as u32);
        for ((view, _), node) in &self.nodes {
            w.u32(*view);
            node.encode(w);
        }
        w.u32(self.dentry_count() as u32);
        for ((view, parent), m) in &self.dentries {
            for (name, d) in m {
                w.u32(*view);
                w.u64(*parent);
                w.bytes(name);
                w.u64(d.ino);
            }
        }
        w.u32(self.locks.len() as u32);
        for ((view, ino, owner), rec) in &self.locks {
            w.u32(*view);
            w.u64(*ino);
            w.bytes(owner);
            rec.encode(w);
        }
        w.u32(self.refs.len() as u32);
        for (d, rec) in &self.refs {
            w.bytes(d);
            rec.encode(w);
        }
        // ---- v3 的遗留段：v4 里没有了（四张专用控制面表）----
        //
        // 迁移工具读老文件时靠这四段的空计数字段定位到后面的通用表段；反过来
        // 造老文件时也要把它们补上。v4 的 `State` 里没有那四张表，所以只能写 0。
        if ver == SNAP_LEGACY_VERSION {
            w.u32(0); // keys
            w.u32(0); // audit
            w.u64(0); // next_audit_seq
            w.u32(0); // defs
            w.u32(0); // placement
        }
        // ---- v3 起：通用表 ----
        {
            w.u32(self.tables.len() as u32);
            for t in self.tables.values() {
                w.u32(t.id);
                t.def.encode(w);
            }
            w.u32(self.next_table_id);
            // 行数要先扫一遍才能写计数段：`rows` 是分层的，`len()` 是表数不是行数
            //（与上面 `dentry_count()` 同一个坑）。
            w.u32(self.row_count() as u32);
            for (tid, m) in &self.rows {
                for row in m.values() {
                    w.u32(*tid);
                    row.encode(w);
                }
            }
        }
        // `row_index` 不写：它由 `rows` + def 在载入时重建，写进磁盘格式就等于
        // 多一份可以互相矛盾的权威（与 `Dent::kind` 同一条理由）。
    }

    /// 载入快照。版本位不是 [`SNAP_VERSION`] 就拒 —— 包括上一代：常规启动路径
    /// 永远不开兼容口子，静默收下旧文件等于用错的布局解释已有的字节。
    /// 旧目录的出路是 `treedb-migrate`（§6.5），错误消息直接把它指出来。
    pub fn load(r: &mut Rd) -> Result<State> {
        Self::load_gate(r, false)
    }

    /// 迁移工具专用的载入：额外接受 [`SNAP_LEGACY_VERSION`]。
    ///
    /// 与 [`State::load`] 的唯一差别就是为了「动手之前先把输入看清楚」：只多认
    /// 一代。buffer 是**正文**（尾巴已由 [`State::snapshot_split`] 切掉），
    /// 正文必须被布局刚好吃完，多一个字节都说明这文件不是它自称的那个版本，
    /// 宁可不改也不猜。
    /// 解出来的 `State` 与解 v3 文件得到的完全同形（表与行两张空表、派生结构
    /// 为空），所以迁移只是换个布局写回去，中间不发生任何语义翻译。
    pub fn load_for_migration(r: &mut Rd) -> Result<State> {
        Self::load_gate(r, true)
    }

    /// 只读版本位，不碰正文。`treedb-migrate` 靠它决定要不要动手，
    /// 也靠它把「不认识的版本」和「认识但需要迁移的版本」分开报。
    pub fn snapshot_version(raw: &[u8]) -> Result<u32> {
        if raw.len() < 4 {
            return Err(Error::Codec(format!(
                "snapshot is {} bytes, shorter than its 4-byte version header",
                raw.len()
            )));
        }
        Ok(u32::from_le_bytes(raw[..4].try_into().unwrap()))
    }

    fn load_gate(r: &mut Rd, allow_legacy: bool) -> Result<State> {
        let ver = r.u32()?;
        let legacy = ver == SNAP_LEGACY_VERSION;
        if ver != SNAP_VERSION {
            if allow_legacy && legacy {
                // 迁移工具读老文件：下面跳过四个遗留段。
            } else if legacy {
                return Err(Error::Config(format!(
                    "snapshot version {ver} is one generation behind (this build writes \
                     {SNAP_VERSION}): stop the server and run treedb-migrate --dir <data dir>, \
                     which rewrites the snapshot in place and leaves the WAL alone"
                )));
            } else {
                return Err(Error::Config(format!(
                    "snapshot version {ver} unsupported (this build writes {SNAP_VERSION})"
                )));
            }
        }
        let mut s = State::new();
        let n = r.u32()?;
        for _ in 0..n {
            let name = r.bytes()?;
            let meta = ViewMeta::decode(r)?;
            s.view_by_id.insert(meta.id, name.clone());
            s.views.insert(name, meta);
        }
        s.next_view_id = r.u32()?;
        let n = r.u32()?;
        for _ in 0..n {
            let view = r.u32()?;
            let node = Node::decode(r)?;
            let ino = node.ino;
            s.nodes.insert((view, ino), node);
        }
        let n = r.u32()?;
        for _ in 0..n {
            let view = r.u32()?;
            let parent = r.u64()?;
            let name = r.bytes()?;
            let ino = r.u64()?;
            // nodes 段先于本段载入，故 kind 就地可推；推不出来留哨兵，读侧兜底。
            let kind = s.node_kind(view, ino);
            s.dentries
                .entry((view, parent))
                .or_default()
                .insert(name, Dent { ino, kind });
        }
        let n = r.u32()?;
        for _ in 0..n {
            let view = r.u32()?;
            let ino = r.u64()?;
            let owner = r.bytes()?;
            let rec = LockRec::decode(r)?;
            s.locks.insert((view, ino, owner), rec);
        }
        let n = r.u32()?;
        for _ in 0..n {
            let d = r.bytes()?;
            let rec = RefRec::decode(r)?;
            s.refs.insert(d, rec);
        }
        if legacy {
            // v3 在 `refs` 之后还有四段专用控制面表（keys / audit +
            // next_audit_seq / defs / placement）。v4 里它们已经不存在，只有
            // 空段才能转：非空就是一个「删了就丢数据」的升级，不能静默做——
            // 接入侧改成通用表之后这四段应该一直是空的（§10 阶段 C 3 末）。
            let keys = r.u32()?;
            let audit = r.u32()?;
            r.u64()?; // next_audit_seq
            let defs = r.u32()?;
            let places = r.u32()?;
            if keys + audit + defs + places != 0 {
                return Err(Error::Config(format!(
                    "snapshot version {SNAP_LEGACY_VERSION} carries {keys} key(s), {audit} \
                     audit row(s), {defs} def(s) and {places} placement(s) in the four \
                     control-plane tables that version {SNAP_VERSION} no longer has: move \
                     them into general tables with the old build first (its `control-migrate \
                     --to engine` does exactly that), or they would be dropped"
                )));
            }
        }
        // ---- v3 起：通用表 ----
        {
            let n = r.u32()? as usize;
            if n > MAX_TABLE_ITEMS {
                return Err(Error::Config(format!(
                    "snapshot lists {n} tables, over {MAX_TABLE_ITEMS}"
                )));
            }
            // 计数上限只为拒敌意输入；BTreeMap 没有预留容量这回事，逐项插进去就行。
            for _ in 0..n {
                let id = r.u32()?;
                let def = TableDef::decode(r)?;
                s.table_by_id.insert(id, def.name.clone());
                if id >= s.next_table_id {
                    s.next_table_id = id + 1;
                }
                s.tables.insert(def.name.clone(), TableMeta { id, def });
            }
            // 取两个值的较大者：旧快照里 next_table_id 写得比实际 id 小也不能
            // 让重号发生（与 `Log::PutTable` 那条 `>=` 同一个守口）。
            s.next_table_id = s.next_table_id.max(r.u32()?);
            let n = r.u32()? as usize;
            if n > MAX_TABLE_ITEMS {
                return Err(Error::Config(format!(
                    "snapshot lists {n} rows, over {MAX_TABLE_ITEMS}"
                )));
            }
            for _ in 0..n {
                let tid = r.u32()?;
                let row = RowRec::decode(r)?;
                let cols = s.indexed_cols(tid);
                s.index_row(tid, &row, &cols);
                s.rows.entry(tid).or_default().insert(row.key.clone(), row);
            }
        }
        // 正文必须被布局**刚好**吃完。尾巴（crc + seq）由调用方先用
        // [`State::snapshot_split`] 切掉，所以这里剩下任何一个字节都说明
        // 这文件不是它自称的那个版本 —— 要么是更新的布局，要么是坏文件。
        // 常规启动路径同样走这条检查：以前只有迁移入口查，于是「正文后面
        // 挂了尾巴」的目录能被静默开起来。
        if r.remaining() != 0 {
            return Err(Error::Codec(format!(
                "snapshot body does not match its version {ver}: {} byte(s) trail the payload",
                r.remaining()
            )));
        }
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::model::{ColumnDef, Kind, COL_INDEX, COL_UNIQUE};

    fn node(ino: u64, parent: u64, name: &[u8], kind: Kind) -> Node {
        Node {
            ino,
            parent,
            name: name.to_vec(),
            kind,
            mode: 0o644,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: 1,
            atime: 0,
            mtime: 0,
            ctime: 0,
            data_ref: Vec::new(),
            link: Vec::new(),
        }
    }

    #[test]
    fn log_codec_round_trip_all_variants() {
        let logs = vec![
            Log::PutView {
                name: b"alice".to_vec(),
                meta: ViewMeta {
                    id: 1,
                    root: 1,
                    next_ino: 2,
                },
            },
            Log::PurgeView {
                name: b"alice".to_vec(),
                view: 1,
            },
            Log::PutNode {
                view: 1,
                node: node(2, 1, b"a", Kind::File),
            },
            Log::DelNode { view: 1, ino: 2 },
            Log::PutDentry {
                view: 1,
                parent: 1,
                name: b"a".to_vec(),
                ino: 2,
            },
            Log::DelDentry {
                view: 1,
                parent: 1,
                name: b"a".to_vec(),
            },
            Log::PutLock {
                view: 1,
                ino: 2,
                owner: b"o".to_vec(),
                rec: LockRec {
                    kind: 1,
                    lease_expiry: -7,
                },
            },
            Log::DelLock {
                view: 1,
                ino: 2,
                owner: b"o".to_vec(),
            },
            Log::PutRef {
                data_ref: b"r5".to_vec(),
                rec: RefRec {
                    count: 2,
                    bytes: 100,
                },
            },
            Log::DelRef { data_ref: b"r5".to_vec() },
            Log::PutTable {
                id: 4,
                def: TableDef {
                    name: b"kv".to_vec(),
                    columns: vec![
                        ColumnDef { name: b"a".to_vec(), flags: COL_UNIQUE },
                        ColumnDef { name: b"b".to_vec(), flags: 0 },
                    ],
                },
            },
            Log::DelTable { id: 4, name: b"kv".to_vec() },
            Log::AddColumn {
                id: 4,
                def: TableDef {
                    name: b"kv".to_vec(),
                    columns: vec![
                        ColumnDef { name: b"a".to_vec(), flags: COL_UNIQUE },
                        ColumnDef { name: b"b".to_vec(), flags: 0 },
                        ColumnDef { name: b"c".to_vec(), flags: COL_INDEX },
                    ],
                },
            },
            Log::PutRow {
                table: 4,
                row: RowRec { key: b"k1".to_vec(), cols: vec![b"v1".to_vec(), Vec::new()] },
            },
            Log::DelRow { table: 4, key: b"k1".to_vec() },
            // 批量形状那三条（tag 25–27）。`DelRange` 给一组非空区间，才能验到
            // 两个 bytes 字段不是只过了「空」那一支。
            Log::ClearTable { table: 4 },
            Log::DelRange {
                table: 4,
                column: 1,
                lo: b"v1".to_vec(),
                hi: b"v9".to_vec(),
                max: 1000,
            },
            Log::RenameTable {
                id: 4,
                from: b"kv".to_vec(),
                to: b"kv2".to_vec(),
            },
            // 容器：子日志要跨变体，才能证明「嵌套只拦容器、不拦普通日志」。
            Log::Batch {
                logs: vec![
                    Log::PutNode { view: 3, node: node(5, 1, b"d", Kind::Dir) },
                    Log::DelRow { table: 4, key: b"k2".to_vec() },
                ],
            },
            Log::Batch { logs: Vec::new() },
        ];
        // 语料是手维护的，所以给它一道闸门：新增 `Log` 变体而不补进这里，这条
        // 断言就红（与 `tests/read_scaling.rs` 给 op 语料设的那两个数同一个作用）。
        assert_eq!(logs.len(), 20, "Log 语料必须覆盖全部变体");
        for log in &logs {
            let mut w = W::new();
            log.encode(&mut w);
            let b = w.finish();
            let mut r = Rd::new(&b);
            let back = Log::decode(&mut r).unwrap();
            assert_eq!(*log, back);
            assert_eq!(r.remaining(), 0);
        }
    }

    #[test]
    fn apply_semantics_are_idempotent_upserts() {
        let mut s = State::new();
        let put = Log::PutNode {
            view: 1,
            node: node(2, 1, b"a", Kind::File),
        };
        s.apply(&put);
        s.apply(&put);
        assert_eq!(s.nodes.len(), 1);
        // count=0 的 ref 行自动消失（账本不留零行）。
        s.apply(&Log::PutRef {
            data_ref: b"r9".to_vec(),
            rec: RefRec {
                count: 0,
                bytes: 0,
            },
        });
        assert!(s.refs.is_empty());
        s.apply(&Log::PutRef {
            data_ref: b"r9".to_vec(),
            rec: RefRec {
                count: 1,
                bytes: 10,
            },
        });
        assert_eq!(s.refs.get(b"r9".as_slice()).unwrap().count, 1);
    }

    #[test]
    fn purge_view_cascades_all_scoped_rows() {
        let mut s = State::new();
        s.apply(&Log::PutView {
            name: b"a".to_vec(),
            meta: ViewMeta {
                id: 1,
                root: 1,
                next_ino: 3,
            },
        });
        s.apply(&Log::PutNode {
            view: 1,
            node: node(1, 0, b"", Kind::Dir),
        });
        s.apply(&Log::PutNode {
            view: 1,
            node: node(2, 1, b"f", Kind::File),
        });
        s.apply(&Log::PutDentry {
            view: 1,
            parent: 1,
            name: b"f".to_vec(),
            ino: 2,
        });
        s.apply(&Log::PutLock {
            view: 1,
            ino: 2,
            owner: b"o".to_vec(),
            rec: LockRec {
                kind: 1,
                lease_expiry: 0,
            },
        });
        // 另一个视图的行不能被牵连。
        s.apply(&Log::PutNode {
            view: 2,
            node: node(1, 0, b"", Kind::Dir),
        });
        s.apply(&Log::PurgeView {
            name: b"a".to_vec(),
            view: 1,
        });
        assert!(s.views.is_empty());
        assert_eq!(s.nodes.len(), 1);
        assert!(s.nodes.contains_key(&(2, 1)));
        assert!(s.dentries.is_empty());
        assert!(s.locks.is_empty());
    }

    /// readdir 游标分页：按 name 字节序，`after` 本身不重复出现。
    #[test]
    fn read_dir_is_name_ordered_and_cursor_paginates() {
        let mut s = State::new();
        for (i, name) in [b"b".as_slice(), b"a", b"c", b"a.d"].iter().enumerate() {
            s.apply(&Log::PutDentry {
                view: 1,
                parent: 1,
                name: name.to_vec(),
                ino: 10 + i as u64,
            });
        }
        // 另一个目录/另一个视图的行不能漏进来。
        s.apply(&Log::PutDentry {
            view: 1,
            parent: 2,
            name: b"z".to_vec(),
            ino: 99,
        });
        s.apply(&Log::PutDentry {
            view: 2,
            parent: 1,
            name: b"z".to_vec(),
            ino: 98,
        });
        let all: Vec<Vec<u8>> = s
            .read_dir(1, 1, &[], 100)
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        let exp: Vec<Vec<u8>> = vec![b"a".to_vec(), b"a.d".to_vec(), b"b".to_vec(), b"c".to_vec()];
        assert_eq!(all, exp);
        let p2 = s.read_dir(1, 1, b"a.d", 2);
        assert_eq!(
            p2.into_iter().map(|(n, _)| n).collect::<Vec<_>>(),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        assert!(s.read_dir(1, 1, b"c", 10).is_empty());
        assert!(s.dir_empty(1, 2) == false);
        assert!(s.dir_empty(1, 3));
    }

    /// 快照往返：node 的 (view, ino) 主键必须原样回来——早期版本用
    /// parent 低 32 位猜 view id，跨视图相同 ino 的行会互相覆盖。
    #[test]
    fn snapshot_round_trip_preserves_node_keys() {
        let mut s = State::new();
        for (view, ino) in [(1u32, 7u64), (2, 7), (2, 8)] {
            s.apply(&Log::PutNode {
                view,
                node: node(ino, 1, b"x", Kind::File),
            });
        }
        s.apply(&Log::PutView {
            name: b"a".to_vec(),
            meta: ViewMeta { id: 1, root: 1, next_ino: 9 },
        });
        let mut w = W::new();
        s.save(&mut w);
        let b = w.finish();
        let mut r = Rd::new(&b);
        let back = State::load(&mut r).unwrap();
        assert_eq!(r.remaining(), 0);
        assert_eq!(back.nodes.len(), 3);
        assert!(back.nodes.contains_key(&(1, 7)));
        assert!(back.nodes.contains_key(&(2, 7)));
        assert!(back.nodes.contains_key(&(2, 8)));
        assert_eq!(back.views, s.views);
    }

    /// 两层 dentry 表的四条契约：条数与目录数分开、借位零分配查找、
    /// kind 冗余不进快照字节、清空后的目录不留外层空表。
    #[test]
    fn dentries_are_two_level_and_kind_survives_snapshot() {
        let mut s = State::new();
        s.apply(&Log::PutView {
            name: b"v".to_vec(),
            meta: ViewMeta { id: 1, root: 1, next_ino: 9 },
        });
        for (ino, name, kind) in [(2u64, b"a".as_slice(), Kind::File), (3, b"d", Kind::Dir)] {
            s.apply(&Log::PutNode { view: 1, node: node(ino, 1, name, kind) });
            s.apply(&Log::PutDentry {
                view: 1,
                parent: 1,
                name: name.to_vec(),
                ino,
            });
        }
        // `.len()` 是目录数，`dentry_count()` 才是条数：两者混用会把 stats
        // 与快照计数写成 1。
        assert_eq!(s.dentries.len(), 1);
        assert_eq!(s.dentry_count(), 2);
        // 借位查找：调用方手里只有 &[u8]，查一次表不用复制名字。
        assert_eq!(
            s.dentry(1, 1, b"a"),
            Some(Dent { ino: 2, kind: Kind::File.code() })
        );
        assert_eq!(
            s.dentry(1, 1, b"d"),
            Some(Dent { ino: 3, kind: Kind::Dir.code() })
        );
        assert_eq!(s.dentry(1, 1, b"zz"), None);

        // kind 是推出来的冗余字段，不占快照一个字节：往返后必须从 nodes
        // 重新推出同样的值——否则就是快照格式被改了却没升 SNAPSHOT_VERSION。
        let mut w = W::new();
        s.save(&mut w);
        let b = w.finish();
        let mut r = Rd::new(&b);
        let back = State::load(&mut r).unwrap();
        assert_eq!(r.remaining(), 0);
        assert_eq!(back, s, "快照往返必须逐字段相等（含冗余的 kind）");

        for name in [b"a".as_slice(), b"d"] {
            s.apply(&Log::DelDentry { view: 1, parent: 1, name: name.to_vec() });
        }
        assert_eq!(s.dentry_count(), 0);
        assert!(s.dentries.is_empty(), "空内层表不能留在外层");
        assert!(s.dir_empty(1, 1));
    }

    fn page_keys(rows: &[RowRec]) -> Vec<Vec<u8>> {
        rows.iter().map(|r| r.key.clone()).collect()
    }

    /// 通用表的五条契约：id 正向表同批维护、二级索引随覆盖写更新、游标翻页
    /// 不重不漏、索引不占快照字节、删表级联不留残留。
    #[test]
    fn generic_tables_keep_rows_and_rebuild_indexes() {
        let mut s = State::new();
        s.apply(&Log::PutTable {
            id: 0,
            def: TableDef {
                name: b"kv".to_vec(),
                columns: vec![
                    ColumnDef { name: b"a".to_vec(), flags: COL_UNIQUE },
                    ColumnDef { name: b"b".to_vec(), flags: COL_INDEX },
                ],
            },
        });
        assert_eq!(
            s.table_by_id.get(&0).map(|n| n.as_slice()),
            Some(&b"kv"[..]),
            "行与索引只带 id，正向表必须同批建起来"
        );
        assert_eq!(s.next_table_id, 1, "id 分配也要从日志里推回来");
        assert_eq!(s.indexed_cols(0), vec![0, 1]);

        for (key, va, vb) in [
            (b"k1".as_slice(), b"v1".as_slice(), b"x".as_slice()),
            (b"k2", b"v2", b"x"),
            (b"k3", b"v3", b"y"),
        ] {
            s.apply(&Log::PutRow {
                table: 0,
                row: RowRec { key: key.to_vec(), cols: vec![va.to_vec(), vb.to_vec()] },
            });
        }
        // `rows.len()` 是表数，`row_count()` 才是行数 —— 与 dentries 同一个坑。
        assert_eq!(s.rows.len(), 1);
        assert_eq!(s.row_count(), 3);
        assert_eq!(s.index_keys(0, 0, b"v2"), vec![b"k2".to_vec()]);
        assert_eq!(
            s.index_keys(0, 1, b"x"),
            vec![b"k1".to_vec(), b"k2".to_vec()],
            "同值多行按主键序"
        );
        assert!(s.index_keys(0, 1, b"zz").is_empty());

        // 覆盖写：旧值必须从索引里摘掉，否则唯一列会同时挂着两个主键。
        s.apply(&Log::PutRow {
            table: 0,
            row: RowRec { key: b"k2".to_vec(), cols: vec![b"v9".to_vec(), b"x".to_vec()] },
        });
        assert!(s.index_keys(0, 0, b"v2").is_empty(), "旧值没摘干净");
        assert_eq!(s.index_keys(0, 0, b"v9"), vec![b"k2".to_vec()]);

        // 游标 = 上一页最后一行的主键，不含本身：翻完所有页既不重也不漏。
        let (p1, end1) = s.row_page(0, &[], 2);
        assert_eq!(page_keys(&p1), vec![b"k1".to_vec(), b"k2".to_vec()]);
        assert!(!end1);
        let (p2, end2) = s.row_page(0, &p1.last().unwrap().key, 2);
        assert_eq!(page_keys(&p2), vec![b"k3".to_vec()]);
        assert!(end2);
        let (ix, iend) = s.index_page(0, 1, b"x", &[], 10);
        assert_eq!(page_keys(&ix), vec![b"k1".to_vec(), b"k2".to_vec()]);
        assert!(iend);

        // 索引不进快照：往返后整个 State 逐字段相等，就等于它是被原样重推出来的。
        let mut w = W::new();
        s.save(&mut w);
        let bytes = w.finish();
        let mut r = Rd::new(&bytes);
        let back = State::load(&mut r).unwrap();
        assert_eq!(r.remaining(), 0);
        assert_eq!(back, s, "表/行/next_table_id 必须全回来，索引必须重推成同一个");

        // 删表级联：行、索引项、正向表一条不留。
        s.apply(&Log::DelTable { id: 0, name: b"kv".to_vec() });
        assert!(s.tables.is_empty() && s.table_by_id.is_empty() && s.rows.is_empty());
        assert!(s.row_index.is_empty(), "删表后残留索引项 = 永久泄漏");
        assert_eq!(s.indexed_cols(0), Vec::<u32>::new());
    }

    /// 一份能同时装进 v3 与 v4 布局的状态：v4 里已经没有那四张控制面表，
    /// 所以示例里也不该有它们 —— 有的话这例子本身就造不出 v3 之后的状态。
    fn legacy_sample() -> State {
        let mut s = State::new();
        s.apply(&Log::PutView {
            name: b"alice".to_vec(),
            meta: ViewMeta { id: 1, root: 1, next_ino: 3 },
        });
        s.apply(&Log::PutNode { view: 1, node: node(1, 1, b"", Kind::Dir) });
        s.apply(&Log::PutNode { view: 1, node: node(2, 1, b"a.txt", Kind::File) });
        s.apply(&Log::PutDentry { view: 1, parent: 1, name: b"a.txt".to_vec(), ino: 2 });
        s.apply(&Log::PutLock {
            view: 1,
            ino: 2,
            owner: b"o".to_vec(),
            rec: LockRec { kind: 1, lease_expiry: -7 },
        });
        s.apply(&Log::PutRef {
            data_ref: b"1:4096:dev0".to_vec(),
            rec: RefRec { count: 1, bytes: 4096 },
        });
        s
    }

    /// v3 与 v4 的差别是「段被抽掉」：v3 在 `refs` 之后多出四张控制面表的计数
    /// 与 `next_audit_seq`（共 24 字节），后面才是通用表段。迁移工具靠这 24 字节
    /// 定位，所以 v3 必须能被迁移入口完整解回；常规入口则必须拒收并指出出路。
    #[test]
    fn legacy_snapshot_is_readable_only_by_the_migration_entry() {
        let s = legacy_sample();
        let mut w = W::new();
        s.save_v3(&mut w);
        let raw = w.finish();
        assert_eq!(State::snapshot_version(&raw).unwrap(), SNAP_LEGACY_VERSION);

        let back = State::load_for_migration(&mut Rd::new(&raw)).unwrap();
        assert_eq!(back, s, "v3 的正文必须被同一套解码吃下来");

        // 两代布局只差那 24 字节：4 个 u32 计数 + 1 个 u64 序号。这条断言是
        // 「v3 只多一段、不多别的」的可执行版本。
        let mut w4 = W::new();
        s.save(&mut w4);
        let v4 = w4.finish();
        assert_eq!(raw.len(), v4.len() + 4 + 4 + 8 + 4 + 4);

        // 当前布局走迁移入口也得能解（`--apply` 重跑第二次的幂等路径）。
        assert_eq!(State::load_for_migration(&mut Rd::new(&v4)).unwrap(), s);

        // 常规启动路径不开口子，但拒的时候要指出出路，不能只说「不支持」。
        let err = State::load(&mut Rd::new(&raw)).unwrap_err().to_string();
        assert!(err.contains("treedb-migrate"), "旧目录的出路要写在错里：{err}");

        // 正文后面多一个字节就不是它自称的那个版本。
        let mut extra = raw.clone();
        extra.push(0);
        assert!(State::load_for_migration(&mut Rd::new(&extra)).is_err());
        // 连 8 字节 seq 尾巴都放不下的文件，不是快照。
        assert!(State::snapshot_split(&[0u8; 4]).is_err());
        // 版本位越老越不认：两代之前（v2）没有迁移路径。
        let ancient = 2u32.to_le_bytes().to_vec();
        assert_eq!(State::snapshot_version(&ancient).unwrap(), 2);
        assert!(State::load_for_migration(&mut Rd::new(&ancient)).is_err());
    }

    /// 尾巴自描述：16 字节带 crc（覆盖面是「正文 ‖ seq」），8 字节照收。
    ///
    /// 两代共存是设计不是过渡期残留：旧目录不改一个字节就能开，下一次
    /// checkpoint 自己换成新尾巴。而 crc 覆盖 seq 是为了堵住一个很难查的
    /// 事故：水位被写大 → 启动时直接跳过一批 WAL 记录，状态“干净但少了”。
    #[test]
    fn snapshot_trailer_carries_crc_and_accepts_the_legacy_shape() {
        let s = legacy_sample();
        let mut w = W::new();
        s.save_with_trailer(&mut w, 77);
        let raw = w.finish();

        let (body, seq) = State::snapshot_split(&raw).unwrap();
        assert_eq!(seq, 77);
        assert_eq!(raw.len(), body.len() + SNAP_TRAIL);
        assert_eq!(State::load(&mut Rd::new(body)).unwrap(), s, "正文能被严格入口解回来");

        // 正文里翻一个比特：必须在切尾巴这一步就被拒，不能交给解码器。
        let mut flipped = raw.clone();
        flipped[body.len() / 2] ^= 0x40;
        let err = State::snapshot_split(&flipped).unwrap_err().to_string();
        assert!(err.contains("crc32"), "{err}");

        // 尾巴里的 seq 被写坏同样要拒：它在 crc 的覆盖面里。
        let mut bad_seq = raw.clone();
        let at = raw.len() - 12;
        bad_seq[at] ^= 0x01;
        assert!(
            State::snapshot_split(&bad_seq).is_err(),
            "seq 写坏会让重放跳记录，必须在开门时就拒"
        );

        // 旧尾巴（只有 seq）：照收，正文与水位都取对。
        let mut w2 = W::new();
        s.save(&mut w2);
        let mut legacy = w2.finish();
        assert_eq!(legacy.len(), body.len());
        legacy.extend_from_slice(&77u64.to_le_bytes());
        let (b2, seq2) = State::snapshot_split(&legacy).unwrap();
        assert_eq!((b2, seq2), (body, 77));
        assert_eq!(State::load(&mut Rd::new(b2)).unwrap(), s);
    }

    /// v3 文件里那四张表若还有数据，升级就会把它们静默丢掉 —— 迁移入口必须
    /// 拒，并在错里指出先用旧二进制把数据搬进通用表。空段才允许直接转。
    #[test]
    fn legacy_snapshot_with_control_plane_rows_is_refused() {
        // 空状态的 v3 正文尾部是两段固定形状：24 字节计数段（4×u32 + u64）
        // 紧跟 12 字节的空表段（表数 0、next_table_id、行数 0）。
        let mut w = W::new();
        State::new().save_v3(&mut w);
        let raw = w.finish();
        let at = raw.len() - 12 - 24;
        let mut with_rows = raw.clone();
        with_rows[at..at + 4].copy_from_slice(&1u32.to_le_bytes()); // keys = 1
        let err = State::load_for_migration(&mut Rd::new(&with_rows))
            .unwrap_err()
            .to_string();
        assert!(err.contains("control-migrate"), "要说清楚怎么把数据搬走：{err}");
        assert!(err.contains("key"), "要点名是哪张表：{err}");

        // 空段是允许转的：同一份文件不改就能被解成 v4 的空状态。
        let back = State::load_for_migration(&mut Rd::new(&raw)).unwrap();
        assert_eq!(back, State::new());
    }
}
