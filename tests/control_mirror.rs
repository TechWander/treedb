//! 控制面认证镜像（`KeyStore` + `Mirror`）的两条行为契约。
//!
//! 1. **轮换真的落到 `api_keys.secret_hash`**：PG 提交后镜像必须同步换摘要。
//!    旧实现往 `mirror_meta` 写一条 `rotate_<id>` 了事，`authenticate_fallback`
//!    比的是 `secret_hash`，所以「轮换即作废旧 secret」在 fallback 路径上根本不
//!    成立 —— 轮换恰恰是在 PG 出问题时最常被用到的动作，两头对不上就等于没生效。
//! 2. **`fallback_enabled=false` 在任何 fallback 入口都生效**：曾经只有
//!    `pg_reachable==false` 那条分支看了开关，PG 查询当场报错的那条没有，于是
//!    关掉开关仍会在第一次 PG 错误时从本地镜像发凭据。
//!
//! 需要真实 PG：
//!
//! ```sh
//! TREEDB_PG_URI=postgres://grove:pw@127.0.0.1:5433/treedb_test \
//!     cargo test --features postgres-compat --test control_mirror \
//!         -- --include-ignored --test-threads=1
//! ```
//!
//! `--test-threads=1` 同 `concurrency.rs`：用例会把池顶到 max，并发跑互相抢连接
//! 会造出假失败。镜像落在各自 `tempdir`，不碰磁盘上的正式镜像。
#![cfg(feature = "postgres-compat")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use treedb::persist::Mirror;
use treedb::pool::SharedInstancePool;
use treedb::store::keys::KeyStore;
use treedb::PoolConfig;

fn require_pg() -> String {
    std::env::var("TREEDB_PG_URI").expect(
        "TREEDB_PG_URI must be set to run ignored control-mirror tests, e.g. \
         postgres://user:pw@127.0.0.1:5433/treedb_test",
    )
}

fn pool_for(uri: String, warm: usize, max: usize, checkout_timeout_ms: u64) -> Arc<SharedInstancePool> {
    SharedInstancePool::new(
        uri,
        PoolConfig {
            warm,
            max,
            idle_ttl: Duration::from_millis(60_000),
            checkout_timeout: Duration::from_millis(checkout_timeout_ms),
            sweep_interval: Duration::from_secs(3600),
            statement_timeout: Duration::from_secs(30),
        },
    )
}

/// 本轮用例专属的 label 前缀，方便事后辨认（不落 PG 的任何 schema 名）。
fn tag() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    format!("cm{}{:05}", std::process::id() % 1000, nanos % 100_000)
}

// ---- 1. 轮换必须让镜像也跟着作废旧 secret ----------------------------------

#[test]
#[ignore = "requires TREEDB_PG_URI"]
fn a_rotation_invalidates_the_old_secret_on_the_mirror() {
    let uri = require_pg();
    let t = tag();
    let dir = tempfile::tempdir().expect("mirror dir");
    let pool = pool_for(uri, 1, 4, 10_000);
    let mirror = Arc::new(Mirror::open(dir.path()).expect("mirror open"));
    let reachable = Arc::new(AtomicBool::new(true));
    let store = KeyStore::new(
        Arc::clone(&pool),
        Some(Arc::clone(&mirror)),
        Arc::clone(&reachable),
        true,
    )
    .expect("keystore init");

    let created = store
        .create(&format!("{t}rot"), "any", Some("v"), Some("owner"), None, None, None, false)
        .expect("create");
    // 先把镜像跑通：create 的 write-through 应让本地就能认证。
    reachable.store(false, Ordering::Relaxed);
    store
        .authenticate(&created.id, &created.secret)
        .expect("mirror must know the freshly created key");

    let rotated = store.rotate(&created.id).expect("rotate");
    assert_ne!(rotated.secret, created.secret, "rotate must mint a new secret");

    // 关键断言：PG 不可达时走镜像，旧 secret 必须已被作废。
    let err = store
        .authenticate(&created.id, &created.secret)
        .expect_err("old secret must not survive a rotation in the mirror");
    assert!(
        matches!(err, treedb::error::Error::Denied(_)),
        "expected Denied (bad secret), got {err:?}"
    );
    // 新 secret 在镜像上可用，且身份没变（label/view/owner 仍是创建那一行）。
    let authed = store
        .authenticate(&created.id, &rotated.secret)
        .expect("new secret must work through the mirror");
    assert_eq!(authed.label, format!("{t}rot"));
    assert_eq!(authed.view.as_deref(), Some("v"));
    assert_eq!(authed.owner.as_deref(), Some("owner"));

    // 权威侧同一结论：PG 恢复后旧 secret 同样被拒、新 secret 通过。
    // 这一句钉的是"镜像不是唯一被改的一方"，两边不一致才是真问题。
    reachable.store(true, Ordering::Relaxed);
    assert!(matches!(
        store.authenticate(&created.id, &created.secret),
        Err(treedb::error::Error::Denied(_))
    ));
    store
        .authenticate(&created.id, &rotated.secret)
        .expect("PG must accept the rotated secret");

    // 撤销也一样：镜像留着 revoked_at IS NULL 的话，被踢掉的 key 还能离线登录。
    store.revoke(&created.id).expect("revoke");
    reachable.store(false, Ordering::Relaxed);
    let err = store
        .authenticate(&created.id, &rotated.secret)
        .expect_err("revoked key must not authenticate via the mirror");
    assert!(
        matches!(err, treedb::error::Error::Denied(_)),
        "expected Denied (revoked), got {err:?}"
    );
}

// ---- 2. fallback 开关覆盖 PG 当场报错那条路径 ------------------------------

/// 把唯一的连接占住，让 `fetch_key` 在 checkout 上超时 —— 这是"PG 侧真出错"
/// 那条分支，不是 `pg_reachable` 已经是 false 的那条。两条都得听开关。
#[test]
#[ignore = "requires TREEDB_PG_URI"]
fn fallback_stays_off_when_the_pg_query_itself_errors() {
    let uri = require_pg();
    let t = tag();
    let dir = tempfile::tempdir().expect("mirror dir");
    // max=1：占住之后第二个 checkout 必然超时（300ms 足够判定，又不至于让用例变慢）。
    let pool = pool_for(uri, 1, 1, 300);
    let mirror = Arc::new(Mirror::open(dir.path()).expect("mirror open"));
    let reach_on = Arc::new(AtomicBool::new(true));
    let reach_off = Arc::new(AtomicBool::new(true));

    let on = KeyStore::new(
        Arc::clone(&pool),
        Some(Arc::clone(&mirror)),
        Arc::clone(&reach_on),
        true,
    )
    .expect("keystore on");
    let off = KeyStore::new(
        Arc::clone(&pool),
        Some(Arc::clone(&mirror)),
        Arc::clone(&reach_off),
        false,
    )
    .expect("keystore off");

    let k_on = on
        .create(&format!("{t}on"), "any", None, None, None, None, None, false)
        .expect("create on");
    let k_off = off
        .create(&format!("{t}off"), "any", None, None, None, None, None, false)
        .expect("create off");

    let hold = pool.begin_control_tx().expect("hold the only conn");

    // 对照组：开关打开时，PG 报错确实会落到镜像 —— 没有这一步，下面的断言
    // 可能只是因为"两边都失败"而假绿。
    on.authenticate(&k_on.id, &k_on.secret)
        .expect("fallback must serve from the mirror when enabled");

    // 实验组：同一个 PG 错误、同样有镜像行，关掉开关就不许发凭据。
    let err = off
        .authenticate(&k_off.id, &k_off.secret)
        .expect_err("fallback_enabled=false must block the mirror");
    assert!(
        !matches!(err, treedb::error::Error::Denied(_)),
        "the failure must be 'cannot answer', not 'this credential is bad': {err:?}"
    );
    // 第二次调用走的是 `pg_reachable==false` 那条分支，结论必须一样。
    assert!(off.authenticate(&k_off.id, &k_off.secret).is_err());

    drop(hold);
    // 连接归还后 PG 路径恢复，证明上面拒绝的成因是“开关”而不是“密钥本身坏了”。
    // 注意 `authenticate` 一旦把 `pg_reachable` 判成 false 就不再自己试 PG，
    // 回到 PG 靠外部探活写回这只 flag —— 测试里就扮一下探活。
    reach_off.store(true, Ordering::Relaxed);
    off.authenticate(&k_off.id, &k_off.secret)
        .expect("PG path works again once the pool is free");
}

// ---- 3. 镜像行缺失时宁可拒服 ----------------------------------------------

/// 镜像里没这行（比如 key 是在镜像关掉期间建的）时，fallback 打开也必须报
/// `Unavailable` 而不是"认证成功但属性为空"。顺手钉住 rotate 不会凭空造行。
#[test]
#[ignore = "requires TREEDB_PG_URI"]
fn an_unmirrored_key_is_not_served_by_fallback() {
    let uri = require_pg();
    let t = tag();
    let pool = pool_for(uri, 1, 4, 10_000);
    let reachable = Arc::new(AtomicBool::new(true));
    let store = KeyStore::new(
        Arc::clone(&pool),
        None,
        Arc::clone(&reachable),
        true,
    )
    .expect("keystore init");
    let k = store
        .create(&format!("{t}none"), "any", None, None, None, None, None, false)
        .expect("create without a mirror");

    reachable.store(false, Ordering::Relaxed);
    let err = store
        .authenticate(&k.id, &k.secret)
        .expect_err("no mirror means fallback cannot answer");
    assert!(
        matches!(err, treedb::error::Error::Unavailable(_)),
        "expected Unavailable, got {err:?}"
    );

    // 有镜像但从没同步过这行：rotate 走 UPDATE，不该造出一行来。
    let dir2 = tempfile::tempdir().expect("mirror dir 2");
    let m2 = Arc::new(Mirror::open(dir2.path()).expect("mirror open 2"));
    reachable.store(true, Ordering::Relaxed);
    let store2 = KeyStore::new(
        Arc::clone(&pool),
        Some(Arc::clone(&m2)),
        Arc::clone(&reachable),
        true,
    )
    .expect("keystore 2 init");
    let r2 = store2.rotate(&k.id).expect("rotate an existing PG key");
    reachable.store(false, Ordering::Relaxed);
    let err = store2
        .authenticate(&k.id, &r2.secret)
        .expect_err("an empty mirror must not grant access");
    assert!(
        matches!(err, treedb::error::Error::Unavailable(_)),
        "expected Unavailable from an untouched mirror, got {err:?}"
    );
    assert!(m2.live_key_ids().expect("live ids").is_empty());
}
