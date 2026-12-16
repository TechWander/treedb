//! 文档里的 op / Reply / 协议 / 包版本数字 ↔ 代码常量。
//!
//! 报告 Low 4.4（维度 4）。这类数字散在 `docs.html`、`DESIGN.md`、`README.md`、
//! `README.zh.md` 四处
//! 散文里，改代码的人不会收到编译器提醒，所以它真的漂过：本轮实测到的现状是
//! `SecureBegin` 把 op 从 45 抬到 46、控制面档从 8 抬到 9 之后，代码与语料测试都
//! 是对的，`DESIGN.md` §4.2 却还写着「控制面 8 个」（那份清单里也没有 `SecureBegin`），
//! §9 的测试清单那一行还写着「语料 45 条全变体，钉住 45/15/30」「15/22/8」。两处现已
//! 按当轮实跑的常量改回，并由本文件钉住：**每个数字都只许是常量的复述**。
//!
//! 判据是「一条具体句子里的那几个数」，不是「文档里所有『N 个 op』」——后者会命中
//! 「拉起 7 个 optional 依赖」「一次往返摊 32 个 op」「只加三个 op」这类完全不同的账，
//! 把它们当漂移报红。所以规则 = 定位到那一处上下文的完整串，数字部分由常量填出来。
//!
//! 第二条测试是这类检查器的前提：逐条规则往文档里注入一处漂移（把该处数字各抬 1，
//! 包版本加一个后缀），要求该规则必须报红。没有这一步，规则写歪成「永远命中」或
//! 「永远落空」都没人知道。

use std::path::Path;
use treedb::engine::{
    OP_CONTROL, OP_COUNT, OP_NOT_READONLY, OP_READONLY, OP_TRUE_WRITE, PROTOCOL_VERSION,
    REPLY_COUNT,
};

/// 被对账的四份文档（英文首页 `README.md`，中文对译 `README.zh.md`）。
const DOCS: [&str; 4] = ["docs.html", "DESIGN.md", "README.md", "README.zh.md"];

/// 真值集合：全部来自代码，一个都不写在测试里。
struct Truth {
    op: usize,
    reply: usize,
    ro: usize,
    tw: usize,
    ctl: usize,
    not_ro: usize,
    proto: u16,
    pkg: String,
}

fn truth() -> Truth {
    Truth {
        op: OP_COUNT,
        reply: REPLY_COUNT,
        ro: OP_READONLY,
        tw: OP_TRUE_WRITE,
        ctl: OP_CONTROL,
        not_ro: OP_NOT_READONLY,
        proto: PROTOCOL_VERSION,
        pkg: env!("CARGO_PKG_VERSION").into(),
    }
}

/// 注入自测用的「漂移真值」：每个数 +1，包版本加后缀。
fn bumped() -> Truth {
    Truth {
        op: OP_COUNT + 1,
        reply: REPLY_COUNT + 1,
        ro: OP_READONLY + 1,
        tw: OP_TRUE_WRITE + 1,
        ctl: OP_CONTROL + 1,
        not_ro: OP_NOT_READONLY + 1,
        proto: PROTOCOL_VERSION + 1,
        pkg: format!("{}x", env!("CARGO_PKG_VERSION")),
    }
}

struct Rule {
    file: &'static str,
    site: &'static str,
    needle: String,
    min_hits: usize,
}

/// 规则表：`site` 是人看的名字，`needle` 由 `t` 的数字填出。两条测试共用这张表，
/// 所以「漂移长什么样」和「什么算命中」不可能各写各的。
fn rules(t: &Truth) -> Vec<Rule> {
    let mk = |file: &'static str, site: &'static str, needle: String| Rule {
        file,
        site,
        needle,
        min_hits: 1,
    };
    let mk_n = |file: &'static str, site: &'static str, needle: String, min_hits: usize| Rule {
        file,
        site,
        needle,
        min_hits,
    };
    vec![
        // ---- docs.html：§1 架构表 + §14 生成说明 ----
        mk(
            "docs.html",
            "§1 版本芯片",
            format!("当前 HEAD <code>v{}</code>（<code>PROTOCOL_VERSION {}</code>）", t.pkg, t.proto),
        ),
        mk(
            "docs.html",
            "§14 版本芯片",
            format!(
                "（当前 HEAD <code>v{}</code>，<code>PROTOCOL_VERSION {}</code>：v8 强制版本往返",
                t.pkg, t.proto
            ),
        ),
        mk("docs.html", "§1 op 芯片", format!("<span>{} 个 op</span>", t.op)),
        mk(
            "docs.html",
            "§1 线协议行",
            format!(
                "<code>PROTOCOL_VERSION = {}</code>（常量在 <code>src/engine/mod.rs</code>）；\
                 {} 个 op（<code>OP_COUNT</code>），两个布尔判据切成 {} 只读 / {} 真写 / {} \
                 控制面三档（<code>OP_READONLY</code> / <code>OP_TRUE_WRITE</code> / \
                 <code>OP_CONTROL</code>）",
                t.proto, t.op, t.ro, t.tw, t.ctl
            ),
        ),
        mk(
            "docs.html",
            "§14 实跑来源",
            format!("其中 {} 与 {}/{}/{} 取自当轮", t.op, t.ro, t.tw, t.ctl),
        ),
        mk("docs.html", "§14 复核版本", format!("按 v{} 复核于 2026-11-28", t.pkg)),
        // ---- DESIGN.md：状态行 + §4.2 三档 + §9 测试清单 + changelog ----
        mk("DESIGN.md", "状态行", format!("**状态**：v{}（", t.pkg)),
        mk(
            "DESIGN.md",
            "§4.2 三档表头",
            format!("{} 个 op（`engine::OP_COUNT`）分**三档**", t.op),
        ),
        mk(
            "DESIGN.md",
            "§4.2 只读档",
            format!("- **只读 {} 个 = worker 可就地执行集**", t.ro),
        ),
        mk("DESIGN.md", "§4.2 真写档", format!("- **真写 {} 个**", t.tw)),
        mk("DESIGN.md", "§4.2 控制面档", format!("- **控制面 {} 个**：", t.ctl)),
        mk(
            "DESIGN.md",
            "§4.2 常量归属",
            format!("`OP_TRUE_WRITE` / `OP_CONTROL`（{}/{}/{}）三个常量", t.ro, t.tw, t.ctl),
        ),
        mk("DESIGN.md", "§4.2 语料", format!("拿 {} 个 op 的语料", t.op)),
        mk_n("DESIGN.md", "全权限句", format!("全部 {} 个 op", t.op), 3),
        mk("DESIGN.md", "协议版本行", format!("当前 `PROTOCOL_VERSION = {}`", t.proto)),
        mk(
            "DESIGN.md",
            "v9 摘要（紧排）",
            format!(
                "op/reply 45/24→{}/{}，包版本随协议抬到 `{}`",
                t.op, t.reply, t.pkg
            ),
        ),
        mk(
            "DESIGN.md",
            "v9 摘要（散排）",
            format!("reply 计数 45 / 24 → {} / {}", t.op, t.reply),
        ),
        mk(
            "DESIGN.md",
            "v9 changelog",
            format!("op/reply 45/24 → {}/{}（`SecureBegin`", t.op, t.reply),
        ),
        mk(
            "DESIGN.md",
            "§9 测试清单（非只读三数）",
            format!(
                "`OP_COUNT`/`OP_READONLY`/`OP_NOT_READONLY`＝{}/{}/{}",
                t.op, t.ro, t.not_ro
            ),
        ),
        mk(
            "DESIGN.md",
            "§9 测试清单（三档三数）",
            format!(
                "`OP_READONLY`/`OP_TRUE_WRITE`/`OP_CONTROL`＝{}/{}/{}",
                t.ro, t.tw, t.ctl
            ),
        ),
        // ---- README.zh.md（中文；英文对译在 README.md）----
        mk(
            "README.zh.md",
            "模块表",
            format!(
                "{} 个 op / {} 个 Reply，条数是常量 `OP_COUNT` / `REPLY_COUNT`",
                t.op, t.reply
            ),
        ),
        mk("README.zh.md", "全权限句", format!("全部 {} 个 op", t.op)),
        mk(
            "README.md",
            "模块表（英文）",
            format!(
                "{} ops and {} replies, counted by the `OP_COUNT` / `REPLY_COUNT` constants",
                t.op, t.reply
            ),
        ),
        mk("README.md", "全权限句（英文）", format!("access to all {} ops", t.op)),
    ]
}

fn doc(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("读 {file} 失败：{e}"))
}

/// 该文档里没对上常量的规则，逐条报出「文档在哪、规则要什么、实际几处命中」。
fn drift(text: &str, all: &[Rule], file: &str) -> Vec<String> {
    let mut out = Vec::new();
    for r in all.iter().filter(|r| r.file == file) {
        let hits = text.matches(r.needle.as_str()).count();
        if hits < r.min_hits {
            // 行号拿 needle 里「不含数字的那一段」去定位：漂了的文档里数字已经不一样，
            // 但上下文还在，取带头（带头太短就用尾巴）才能跳到该改的那一行。
            let head: String = r.needle.chars().take_while(|c| !c.is_ascii_digit()).collect();
            let tail: String = r
                .needle
                .chars()
                .rev()
                .take_while(|c| !c.is_ascii_digit())
                .collect::<String>()
                .chars()
                .rev()
                .collect();
            let anchor = if head.chars().count() >= 6 {
                head.as_str()
            } else if tail.chars().count() >= 6 {
                tail.as_str()
            } else {
                ""
            };
            let line = if anchor.is_empty() {
                0
            } else {
                text.lines()
                    .position(|l| l.contains(anchor))
                    .map(|n| n + 1)
                    .unwrap_or(0)
            };
            out.push(format!(
                "{file}:{line}「{}」：文档里命中 {hits} 次，至少要 {} 次；期望的原文是\n  {}",
                r.site, r.min_hits, r.needle
            ));
        }
    }
    out
}

#[test]
fn doc_numbers_match_the_constants() {
    let all = rules(&truth());
    let mut bad = Vec::new();
    for file in DOCS {
        bad.extend(drift(&doc(file), &all, file));
    }
    assert!(
        bad.is_empty(),
        "文档里的 op/Reply/协议/包版本数字与代码常量对不上（常量：OP_COUNT={} \
         REPLY_COUNT={} 三档={}/{}/{} PROTOCOL_VERSION={} 包={}）：\n{}",
        OP_COUNT,
        REPLY_COUNT,
        OP_READONLY,
        OP_TRUE_WRITE,
        OP_CONTROL,
        PROTOCOL_VERSION,
        env!("CARGO_PKG_VERSION"),
        bad.join("\n")
    );
}

/// 注入自测：每条规则都要能被抓到，否则这张表是装饰。
#[test]
fn the_reconciliation_is_not_vacuous() {
    let real = rules(&truth());
    let fake = rules(&bumped());
    assert_eq!(real.len(), fake.len(), "规则表两条测试共用，长度必须一致");
    let mut silent = Vec::new();
    for (r, d) in real.iter().zip(fake.iter()) {
        assert_eq!((r.file, r.site), (d.file, d.site), "规则表顺序漂了");
        let file = r.file;
        let text = doc(file);
        // 先确认注入本身是「改写了一处真话」，而不是往空处画：
        assert!(
            text.contains(r.needle.as_str()),
            "规则「{}」在 {file} 里本来就不成立，注入自测无从谈起",
            r.site
        );
        assert!(
            !text.contains(d.needle.as_str()),
            "规则「{}」的漂移串本来就在 {file} 里，注入等于没注入",
            r.site
        );
        let mutated = text.replace(r.needle.as_str(), d.needle.as_str());
        if drift(&mutated, std::slice::from_ref(r), file).is_empty() {
            silent.push(format!("{}（{file}）", r.site));
        }
    }
    assert!(
        silent.is_empty(),
        "这些规则注入漂移后仍然不报红，说明它抓不住任何东西：{silent:?}"
    );
    println!("注入自测 OK：{} 条规则全部可被抓到", real.len());
}

/// 取 `anchor` 后面那一串数字。找不到就 `None`，让调用方把它当漂移报红，
/// 而不是当「没这条规则」放行。
fn num_after(text: &str, anchor: &str) -> Option<usize> {
    let i = text.find(anchor)? + anchor.len();
    let digits: String = text[i..].chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

/// 同一个测试总数写在不同文件里，也必须互相对得上。
///
/// 这条规则管的是上一段那种漂移的另一半：`README.zh.md`（及对译 `README.md`）的那两行与 `DESIGN.md` §9
/// 的分档清单说的是同一件事，但改一处不会有人提醒另一处 —— 本轮接手时 HEAD 实跑
/// 328，`README.md` 还写着 327（上一笔加的是一条测试，没回头改这里）。总数本身
/// 没有代码常量可指（一个 target 量不到全套件），所以这里只要求三份文档自洽，
/// 外加 PG 档那句「多出的 N 条」等于两档之差。
#[test]
fn the_docs_agree_on_the_tier_totals() {
    let readme = doc("README.zh.md");
    let readme_en = doc("README.md");
    let design = doc("DESIGN.md");
    let html = doc("docs.html");
    // 四份文档、两个档位：本轮实测到的现状是 `docs.html` 快速开始那两行停在
    // 159 / 190（`README.md` 与 `DESIGN.md` 已经跟着实跑更新），而旧规则只比
    // README ↔ DESIGN，抓不到第三个文件。自洽面必须铺满四份（README 双语各一份）。
    let anchors = [
        ("README 默认档", "README.zh.md", "# 默认档 "),
        ("README PG 档", "README.zh.md", "--features postgres-compat        # "),
        ("README.en 默认档", "README.md", "# default: "),
        ("README.en PG 档", "README.md", "--features postgres-compat        # "),
        ("DESIGN 默认档", "DESIGN.md", "`cargo test --release` = **"),
        ("DESIGN PG 档", "DESIGN.md", "`--features postgres-compat` = **"),
        ("DESIGN 多出的条数", "DESIGN.md", "多出的 "),
        ("docs.html 默认档", "docs.html", "跑测试（默认档 "),
        ("docs.html PG 档", "docs.html", "SQLite 镜像），"),
    ];
    let mut got: Vec<(String, usize)> = Vec::new();
    for (name, file, anchor) in anchors {
        let text = match file {
            "README.zh.md" => &readme,
            "README.md" => &readme_en,
            "DESIGN.md" => &design,
            _ => &html,
        };
        let n = num_after(text, anchor)
            .unwrap_or_else(|| panic!("{name}：在 {file} 里 `{anchor:?}` 后面接不到数字"));
        got.push((name.into(), n));
    }
    let (rd, rp, erd, erp, dd, dp, extra, hd, hp) = (
        got[0].1, got[1].1, got[2].1, got[3].1, got[4].1, got[5].1, got[6].1, got[7].1, got[8].1,
    );
    assert_eq!(rd, dd, "默认档总数：README 写 {rd}，DESIGN.md 写 {dd}");
    assert_eq!(rp, dp, "PG 档总数：README 写 {rp}，DESIGN.md 写 {dp}");
    assert_eq!(
        erd, dd,
        "默认档总数：README.md（英文）写 {erd}，DESIGN.md 写 {dd}"
    );
    assert_eq!(
        erp, dp,
        "PG 档总数：README.md（英文）写 {erp}，DESIGN.md 写 {dp}"
    );
    assert_eq!(hd, dd, "默认档总数：docs.html 写 {hd}，DESIGN.md 写 {dd}");
    assert_eq!(hp, dp, "PG 档总数：docs.html 写 {hp}，DESIGN.md 写 {dp}");
    assert_eq!(
        dp - dd, extra,
        "DESIGN.md 自己说 PG 档多出 {extra} 条，但两档之差是 {} - {} = {}",
        dp,
        dd,
        dp - dd
    );
    println!("档位总数自洽：默认 {dd} / PG {dp} / 多出 {extra}");
}

/// `DESIGN.md` §9 那张表的每一行都写「`tests/x.rs` | **N** |」，那个 N 是该文件
/// 跑出来的条数。它不归 op 常量管，所以本轮它也在漂：`tests/replication.rs` 实跑
/// 22 条，表里还停在 21（v0.10.0 加真进程切主回归那一笔只回头改了 §9 上面那段
/// 分档清单，没改表）。这里把整张表钉到文件本身：N == 该文件里 `#[test]` 的个数
/// 减去 `#[ignore]` 的个数（被 ignore 的不计入 passed）。
///
/// 表内文件都不带 `#[cfg(feature = ...)]` 门控的用例（这轮逐个数过），所以默认档
/// 与 PG 档共用同一个 N；哪天有人往表里的文件加一条带门控的测试，下面那个
/// 「条数对不上」的报错会把它逼出来，而不是让两档悄悄分叉。
#[test]
fn the_test_table_counts_match_the_files() {
    let design = doc("DESIGN.md");
    let rows = table_rows(&design);
    // 解析崩了会拿到空表，那比漏改更危险：先要求这张表确实被读到。
    assert!(
        rows.len() >= 15,
        "DESIGN.md §9 的用例表只解析出 {} 行，判据本身大概已经失效",
        rows.len()
    );
    // 每个文件的实际条数只读一遍：下面要拿它对 18 份注入后的文本反复比对。
    let actuals: Vec<usize> = rows
        .iter()
        .map(|(f, _)| count_tests(&test_src(f)))
        .collect();
    let bad = compare_rows(&rows, &actuals);
    assert!(
        bad.is_empty(),
        "DESIGN.md §9 用例表里的条数与测试文件对不上（表只列了 {} 行，其余文件不在它管辖里）：\n{}",
        rows.len(),
        bad.join("\n")
    );

    // 注入自测：逐行把条数抬 1，那一行必须被报出来。不红就意味着这行判据抓不住东西
    //（比如行首格式一改解析就落空，那 `bad` 永远是空的）。
    let mut silent = Vec::new();
    for i in 0..rows.len() {
        let (file, claimed) = &rows[i];
        let mutated = bump_row(&design, file, *claimed, *claimed + 1);
        let mrows = table_rows(&mutated);
        assert_eq!(
            mrows.len(),
            rows.len(),
            "往 {file} 那行注入 +1 之后，表从 {} 行被解析成 {} 行：注入把结构改坏了",
            rows.len(),
            mrows.len()
        );
        if !compare_rows(&mrows, &actuals)
            .iter()
            .any(|d| d.contains(file.as_str()))
        {
            silent.push(file.clone());
        }
    }
    assert!(
        silent.is_empty(),
        "这些行把条数抬 1 后判据仍不报红，说明它抓不住任何东西：{silent:?}"
    );
    println!(
        "§9 用例表对账 OK：{} 行，逐行注入 +1 全部被抓到",
        rows.len()
    );
}

/// 表里一行：`| \`tests/x.rs\` | **N** | …`。只认这个形状，别的行（表头、说明行、
/// 其它表）自然落空 —— 不需要白名单，因为漏读会被上面那个 `>= 15` 拦住。
fn table_rows(design: &str) -> Vec<(String, usize)> {
    let mut out = Vec::new();
    for line in design.lines() {
        let Some(rest) = line.strip_prefix("| `tests/") else { continue };
        let Some((file, tail)) = rest.split_once('`') else { continue };
        let Some(tail) = tail.strip_prefix(" | **") else { continue };
        let n: String = tail.chars().take_while(|c| c.is_ascii_digit()).collect();
        if n.is_empty() || !tail[n.len()..].starts_with("**") {
            continue;
        }
        out.push((file.to_string(), n.parse().expect("刚才确认过全是数字")));
    }
    out
}

/// 文档说的条数 ↔ 文件里的条数，按下标一一对齐（注入只改数字，不改行的次序）。
fn compare_rows(rows: &[(String, usize)], actuals: &[usize]) -> Vec<String> {
    rows.iter()
        .zip(actuals)
        .filter(|((_, claimed), actual)| claimed != *actual)
        .map(|((file, claimed), actual)| {
            format!("表里 `tests/{file}` 写 {claimed} 条，文件里 `#[test]` 减 `#[ignore]` 是 {actual} 条")
        })
        .collect()
}

/// 一个测试文件真会跑出的条数：`#[test]` 减去 `#[ignore]`。后者只手动跑，不计入
/// passed，所以文档里的 N 也不该算它。两个数各数各的，属性书写次序不参与判断。
fn count_tests(text: &str) -> usize {
    let (mut t, mut ig) = (0usize, 0usize);
    for line in text.lines() {
        let l = line.trim_start();
        if l.starts_with("#[test]") {
            t += 1;
        } else if l.starts_with("#[ignore") {
            ig += 1;
        }
    }
    t.saturating_sub(ig)
}

fn test_src(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("读 tests/{file} 失败：{e}"))
}

/// 注入用：把 `{file}` 那一行的条数换成 `to`。前提是该行现在确实写着 `claimed`。
fn bump_row(design: &str, file: &str, claimed: usize, to: usize) -> String {
    let old = format!("| `tests/{file}` | **{claimed}** |");
    let new = format!("| `tests/{file}` | **{to}** |");
    assert!(
        design.contains(&old),
        "注入前提不成立：表里 {file} 那行不是 `{old}`"
    );
    design.replace(&old, &new)
}
