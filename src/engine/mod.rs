//! 自研元数据引擎。
//!
//! 分层（自上而下）：
//!
//! | 模块 | 职责 | 依赖 |
//! |------|------|------|
//! | [`crate::net::server`] | 单线程 epoll 事件循环，1 fd/连接 | libc |
//! | [`core`] | 提交流水线：stage → WAL fsync → ack | [`apply`], [`wal`] |
//! | [`apply`] | `Op` → `(logs, reply)` 的 POSIX 语义翻译 | [`mem`], [`model`] |
//! | [`mem`] | 权威内存状态 + 幂等 `Log` + 快照编解码 | [`codec`] |
//! | [`wal`] | CRC 记录帧 + group commit + 崩溃重放 | [`codec`] |
//! | [`model`] / [`codec`] | 协议契约与字节原语 | 无 |
//! | [`sha256`] | 握手用的 SHA-256 / HMAC-SHA256（§4.4） | 无 |
//!
//! 引擎本体只依赖 `libc` + `thiserror` + 标准库；`postgres` / `rusqlite`
//! 只出现在过渡档（[`crate::pool`] / [`crate::store`] / [`crate::persist`]）。

pub mod apply;
pub mod archive;
pub mod codec;
pub mod core;
pub mod dump;
pub mod mem;
pub mod model;
pub mod sha256;
pub mod wal;

pub use archive::{pitr_restore, plan_pitr, Archive, PitrPlan};
pub use codec::{Rd, W};
pub use core::{
    dump_dir, migrate_snapshot, now_ms, probe_snapshot, read_fence, restore_dump, Durability,
    Engine, EngineStats, MigrationOutcome, SnapshotInfo, FENCE_FILE, LOCK_SWEEP_BATCH,
};
pub use dump::{Dump, DumpCounts, DUMP_MAGIC, DUMP_VERSION};
pub use mem::{Log, State, SNAP_LEGACY_VERSION, SNAP_MAGIC, SNAP_TRAIL, SNAP_TRAIL_LEGACY, SNAP_VERSION};
pub use model::{
    Names, Op, Reply, NONCE_LEN, OP_CONTROL, OP_COUNT, OP_NOT_READONLY, OP_READONLY, OP_TRUE_WRITE,
    REPLY_COUNT,
};
pub use wal::Wal;

/// 线协议单帧 payload 上限。目录 readdir 一次 10 万条也够；再大直接拒，
/// 避免一个坏连接把内存吃穿。
pub const MAX_FRAME: u32 = 8 * 1024 * 1024;

/// 线协议版本：`Op`/`Reply` 的 tag 空间与字段顺序就是它的字节布局。
///
/// 改既有帧字段顺序/长度、改 `EngineStats` 布局或连接建立语义时要 +1；纯追加
/// op / reply tag 不必升版本，按 `model.rs` 里的全 tag 往返用例补上对应语料。
/// 帧里没有版本位（那是 v1 定的形状），所以 v8 起所有
/// 正常连接必须先交换 `VersionBegin` / `VersionOk`；协商完成前服务端拒绝一切
/// 数据 op，客户端也不退回未协商状态。`Stats.proto_version` 仍可运维查看，但它
/// 只是协商后的交叉核对，不能替代建连闸门。
///
/// 历史：v3 加通用表（`Table*` / `Row*`）与 `ReadDirPlus`；v4 加日志传送那两条
/// 控制面 op（`WalFetch` / `SnapFetch`）与对应应答（`WalBatch` / `SnapChunk`），
/// 并给 `EngineStats` 尾部追加副本水位那几个字段。tag 空间依旧只追加不改旧值，
/// 所以 v3 认识的字节在 v4 里一字未动；但 `Stats` 的尾部多长出一截 —— 上面那
/// 条「旧客户端静默少一个字段」的兼容缺口，v4 正正好踩在 `Stats` 这一个口上。
///
/// v5 加接入认证那两条握手 op（`AuthBegin` / `AuthFinish`）与两条应答
/// （`Challenge` / `AuthOk`），见 §4.4。同样是只追加不改旧值，而且**服务端没启用
/// 认证时一个握手 op 也不会发**，所以 v4 客户端对 v5 服务端逐字照旧 ——
/// 这一版的兼容缺口比 v4 那条窄：`Stats` 的字段布局没动。
///
/// v6 给 `WalBatch` / `SnapChunk` 的**尾部**各加一个 `epoch`（fencing token，
/// §6.6 第 3 条）。这一版是**不兼容**的：两个应答各自多一个 u64，v5 的副本解
/// v6 的主会短读报错（大声失败，符合预期），v6 的副本解 v5 的主同样短读。
/// 也就是说追加字段在这里换不来跨版本可用 —— 但换来了更重要的东西：一个
/// 令牌不对的副本，宁可连不上也不能接。所以升级时主与副本一起换，先换主、
/// 副本会经历一段 `primary answered Err` / 短读重试，直到自身也被换掉。
///
/// 那条「加 Reply 变体要 +1」已被收窄（§4.1）：**只追加、不改旧帧**时不用动
/// 版本号 —— 旧客户端不会发新 op，也不会收到新 reply。前四例是 `Link` /
/// `RowRange` / `Batch`+`Reply::Batch` / `TableAddColumn`，第五例是
/// `SnapFetch { len: 0 }` 的探针答复 `Reply::SnapPrefix`（0x0182）：旧副本从不发
/// `len == 0`（`--fetch-bytes 0` 启动时就拒），旧主对它回一个空 `SnapChunk`，
/// 新副本认出这个答复就退回整份重下。
///
/// v7（2026-11-23，§11 第 10 条 M4）删掉了四组专用控制面 op 的 14 个 Op tag
/// （0x0040–0x0062）与 9 个 Reply tag（0x0140–0x0161），`Stats` 的帧里也少了
/// 中间两个 u64（`keys` / `audit`）。删除既有帧不是「只追加」，按 §4.1 的判据
/// 必须抬版本：v6 客户端发 `KeyList` 之类会撞上 `unknown op tag`，读 v6 的
/// `Stats` 也会把后面的字段整体错位 —— 两边都在握手时就 fail-closed，好过
/// 静默解错。
/// v8（2026-11-25）新增 `VersionBegin` 0x0092 / `VersionOk` 0x0192，并把版本
/// 协商设为每条连接的强制第一步。既有帧的字段布局没变，但连接建立语义变了：
/// 旧客户端不协商，新服务端必须拒；新客户端连旧服务端会在 `0x0092` 上大声失败。
/// 这是一次不兼容升级，因此协议与包版本一起从 v0.7.0 抬到 v0.8.0。
/// v9（2026-11-26）在握手完成后追加一个**可选**阶段：`SecureBegin` 0x0093 /
/// `SecureOk` 0x0193，其后整条帧流改走 ChaCha20-Poly1305 记录（§4.5；§4.4
/// 边界清单的第 1 条正是它要补的那一条）。帧的字段布局仍然一字未动，但抬版本的
/// 理由与 v8 同一条判据：**连接建立的语义变了** —— 协商成功的两侧对「`SecureOk`
/// 之后那段字节」的解释不再相同（一边是明文帧，一边是记录），而帧头里没有
/// 版本位可以救它。旧客户端不发 `SecureBegin`，新服务端对它逐字照旧（阶段是
/// 可选的），所以降级方向可用；但运维必须能从 `proto_version` 看出加密是否
/// 真的生效，不能把「能连上」当成「已加密」。
pub const PROTOCOL_VERSION: u16 = 9;
/// 帧头长度：payload 字节数（u32 小端，不含头）。
pub const FRAME_HDR: usize = 4;

/// 把 payload 包成一帧。
pub fn encode_frame(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(FRAME_HDR + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// 把应答编成一帧。事件循环线程和工作池线程都要用它，所以放在引擎层而不是
/// 网络层：worker 在自己线程里就把字节活干完，交回来的只是成品帧。
pub fn reply_frame(reply: &Reply) -> Vec<u8> {
    let mut w = W::new();
    reply.encode(&mut w);
    encode_frame(&w.finish())
}

/// 连接接收缓冲：带 `start` 游标，避免每帧都 `drain(..)` 搬移整块内存。
#[derive(Default)]
pub struct RxBuf {
    data: Vec<u8>,
    start: usize,
}

impl RxBuf {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(cap: usize) -> Self {
        RxBuf {
            data: Vec::with_capacity(cap),
            start: 0,
        }
    }

    pub fn pending(&self) -> usize {
        self.data.len() - self.start
    }

    pub fn extend(&mut self, more: &[u8]) {
        // 攒够一半以上就整体前移，防止只读不消费的连接无限膨胀。
        if self.start > 0 && (self.start >= 4096 || self.start * 2 >= self.data.len()) {
            self.data.copy_within(self.start.., 0);
            self.data.truncate(self.data.len() - self.start);
            self.start = 0;
        }
        self.data.extend_from_slice(more);
    }

    /// 取出一整帧 payload；不足一帧返回 `None`（下次读到再继续）。
    pub fn take_frame(&mut self) -> crate::error::Result<Option<Vec<u8>>> {
        if self.pending() < FRAME_HDR {
            return Ok(None);
        }
        let h = self.data[self.start..self.start + FRAME_HDR]
            .try_into()
            .expect("4-byte slice");
        let len = u32::from_le_bytes(h);
        if len > MAX_FRAME {
            return Err(crate::error::Error::Codec(format!(
                "frame {len} over limit {MAX_FRAME}"
            )));
        }
        if self.pending() < FRAME_HDR + len as usize {
            return Ok(None);
        }
        let s = self.start + FRAME_HDR;
        let out = self.data[s..s + len as usize].to_vec();
        self.start = s + len as usize;
        Ok(Some(out))
    }

    /// 取走全部未消费的字节并清空缓冲。
    ///
    /// 只有一处会用它：[`crate::net::record`] 的切点。那一刻「还剩多少没解完」
    /// 的含义已经从「半个明文帧」变成「若干条记录」，继续让 `take_frame` 按明文
    /// 帧头去读这段字节会把密文当长度字段。所以整段摘走，交给记录层。
    pub fn take_rest(&mut self) -> Vec<u8> {
        let out = self.data[self.start..].to_vec();
        self.data.clear();
        self.start = 0;
        out
    }

    /// peek 帧头声明的长度；不足一个头返回 None。客户端用它判断“下一帧齐了没”。
    pub fn peek_len(&self) -> Option<u32> {
        if self.pending() < FRAME_HDR {
            return None;
        }
        let h = self.data[self.start..self.start + FRAME_HDR]
            .try_into()
            .expect("4-byte slice");
        Some(u32::from_le_bytes(h))
    }

    /// 缓冲里是否已经躺着**一整帧**：帧头齐全，且头里声明的 payload 也已到位。
    ///
    /// 判定与 [`RxBuf::take_frame`] 必须同源 —— 少了 `FRAME_HDR + len` 那一条，
    /// 「半个帧」也算数，按本文档写循环的上层（`while has_frame() { take_frame() }`）
    /// 就会空转。
    ///
    /// 超上限的帧头算 `false`：那不是「一帧还没读完」，是流坏了。这里不冒充错误
    /// 通道，坏流统一由 `take_frame` / `Client::recv` 当场报错；调用方在 `false`
    /// 之后退回 `recv` 也能立刻拿到那个错，不会等。
    pub fn has_frame(&self) -> bool {
        match self.peek_len() {
            Some(len) if len <= MAX_FRAME => self.pending() >= FRAME_HDR + len as usize,
            _ => false,
        }
    }

    /// 直接对缓冲里的帧做迭代式解码（写侧零拷贝路径留给将来用）。
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.pending() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn framing_splits_and_rejoins_across_reads() {
        let a = encode_frame(b"hello");
        let b = encode_frame(b"world!");
        let mut rx = RxBuf::new();
        // 逐字节喂：任何时刻都不该有多余帧被误判。
        for byte in a.iter().chain(b.iter()) {
            rx.extend(&[*byte]);
        }
        assert_eq!(rx.take_frame().unwrap().unwrap(), b"hello");
        assert_eq!(rx.take_frame().unwrap().unwrap(), b"world!");
        assert!(rx.take_frame().unwrap().is_none());
    }

    #[test]
    fn partial_frame_waits_for_more() {
        let f = encode_frame(&[7u8; 100]);
        let mut rx = RxBuf::new();
        rx.extend(&f[..10]);
        assert!(rx.take_frame().unwrap().is_none());
        rx.extend(&f[10..]);
        assert_eq!(rx.take_frame().unwrap().unwrap().len(), 100);
    }

    /// 逐字节喂一帧：在帧尾之前的**任何**一刻都不许说「已有整帧」。
    ///
    /// 旧的 `Client::has_buffered` 只查「帧头齐 + 长度不超上限」，于是 4 字节头
    /// 一到就返 true，而 `take_frame` 那时还给 `None`——按它的文档写
    /// `while has_buffered() { take_frame() }` 的上层会原地空转。这条把两者钉成
    /// 同源，顺带钉住「取走之后不许谎报还有货」。
    #[test]
    fn has_frame_only_lies_when_the_frame_is_whole() {
        let f = encode_frame(&[42u8; 300]);
        let mut rx = RxBuf::new();
        // 只喂到倒数第二个字节：最后一个字节落下的那一刻帧就真齐了。
        for i in 0..f.len() - 1 {
            rx.extend(&f[i..i + 1]);
            assert!(!rx.has_frame(), "第 {i} 字节后就声称有整帧（实得 {} B）", rx.pending());
            assert!(rx.take_frame().unwrap().is_none(), "第 {i} 字节时取走了帧");
        }
        rx.extend(&f[f.len() - 1..]);
        assert!(rx.has_frame());
        assert_eq!(rx.take_frame().unwrap().unwrap().len(), 300);
        assert!(!rx.has_frame(), "取走后 pending={}", rx.pending());
    }

    /// 背靠背多帧：按文档写的循环必须恰好吃完，既不丢帧也不剩半个帧。
    #[test]
    fn has_frame_counts_each_of_several_back_to_back_frames() {
        let mut rx = RxBuf::new();
        rx.extend(&encode_frame(b"alpha"));
        rx.extend(&encode_frame(b"beta"));
        let mut got = Vec::new();
        while rx.has_frame() {
            got.push(rx.take_frame().unwrap().unwrap());
        }
        assert_eq!(got, vec![b"alpha".to_vec(), b"beta".to_vec()]);
        assert_eq!(rx.pending(), 0, "循环必须刚好吃完");
    }

    /// 超上限的帧头不是「还没读够」，是流坏了：`has_frame` 说 `false`，错误从
    /// `take_frame` 当场拿（`oversized_frame_header_is_rejected` 钉住那一路）。
    /// 这里要的是「别把坏流伪装成一帧」，不是「让调用方以为多读点就好」。
    #[test]
    fn has_frame_does_not_massage_an_oversized_header_into_a_frame() {
        let mut rx = RxBuf::new();
        rx.extend(&(MAX_FRAME + 1).to_le_bytes());
        rx.extend(&[0u8; 16]);
        assert!(!rx.has_frame());
        assert!(
            rx.take_frame().is_err(),
            "坏帧头必须从 take_frame 报错，不能靠 has_frame 挡下"
        );
    }

    #[test]
    fn oversized_frame_header_is_rejected() {
        let mut rx = RxBuf::new();
        rx.extend(&(MAX_FRAME + 1).to_le_bytes());
        assert!(rx.take_frame().is_err());
    }

    #[test]
    fn buffer_compacts_instead_of_growing() {
        let mut rx = RxBuf::new();
        for _ in 0..50 {
            rx.extend(&encode_frame(b"0123456789"));
            rx.take_frame().unwrap().unwrap();
        }
        assert!(rx.pending() == 0);
    }
}
