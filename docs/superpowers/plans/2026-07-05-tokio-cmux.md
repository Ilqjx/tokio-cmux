# tokio-cmux 实现计划

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按设计文档 `docs/superpowers/specs/2026-07-04-tokio-cmux-design.md` 用 Rust 实现连接多路复用器 crate `tokio-cmux`，完整对齐 Go 版 cmux 的匹配器与行为语义。

**Architecture:** Sans-IO 匹配内核（匹配器是同步状态机，只吃 `&[u8]`，返回三态结果）+ Tokio 外壳（mux 负责读 socket、喂匹配器、代写 emit 字节、经 mpsc 投递 `MuxConn` 给虚拟 `MuxListener`）。HTTP/2 帧读取器与只解码 HPACK 为内部手写模块。

**Tech Stack:** Rust 2021 / tokio 1.x / bytes / httparse / tokio-util(CancellationToken) / futures-core(Stream)；dev: tonic 0.14 + tonic-health、axum 0.8、tokio-rustls 0.26 + rcgen 0.14、criterion 0.8。

---

## 源材料（实现时随时查阅）

| 内容 | 路径 |
|---|---|
| 设计文档（规范，冲突时以它为准） | `docs/superpowers/specs/2026-07-04-tokio-cmux-design.md` |
| Go 版 cmux 源码（移植来源） | `~/taosdata/project/go/src/cmux/`（cmux.go / matchers.go / patricia.go / buffer.go） |
| Go 版测试（移植来源） | `~/taosdata/project/go/src/cmux/cmux_test.go`、`patricia_test.go`、`example/` |
| Go x/net HPACK（Huffman 码表与测试向量来源） | `~/go/pkg/mod/golang.org/x/net@v0.38.0/http2/hpack/`（tables.go / hpack_test.go） |
| Apache-2.0 许可文本 | `~/taosdata/project/go/src/cmux/LICENSE` |

已核实的环境事实（不必再验证）：

- rustc 1.90.0 已安装；本机 cargo registry 走 rsproxy 镜像，`cargo add`/`cargo build` 正常。
- crates 最新版本：tokio 1.52 / bytes 1.12 / httparse 1.10 / tokio-util 0.7.18 / futures-core 0.3.32 / tonic 0.14.6 / tonic-health 0.14.6 / axum 0.8.9 / tokio-rustls 0.26.4 / rcgen 0.14.8 / criterion 0.8.2 / tokio-stream 0.1.18。
- tonic 0.14 的 `Connected` trait 仍在 `tonic::transport::server::Connected`，由 feature `server` 门控，签名：`type ConnectInfo: Clone + Send + Sync + 'static; fn connect_info(&self) -> Self::ConnectInfo;`。`serve_with_incoming` 约束 `I: Stream<Item = Result<IO, IE>>, IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static`。
- axum 0.8 的 `axum::serve::Listener` trait：`type Io: AsyncRead + AsyncWrite + Unpin + Send + 'static; type Addr: Send; fn accept(&mut self) -> impl Future<Output = (Self::Io, Self::Addr)> + Send; fn local_addr(&self) -> io::Result<Self::Addr>;`（accept 不可失败，出错须自行重试或挂起）。

## 与设计文档的四处落地决策（有意，勿"修复"）

1. **gRPC 集成测试用 `tonic-health` 内置的 Health 服务替代自编 Greeter**。tonic 0.14 已把 prost 代码生成拆到 tonic-prost-build 且依赖系统 protoc；tonic-health 自带预生成的真实 gRPC 服务与客户端，测试覆盖完全等价（真实 tonic 服务器 + 真实 tonic 客户端过 mux 分流），且 CI 无需安装 protoc。
2. **`on_error` 回调签名为 `FnMut(&CmuxError) -> bool`（引用而非值）**。`CmuxError` 含 `io::Error` 不可 Clone；handler 返回 false 时 `serve()` 还要把这个错误返回给调用方，所以 handler 只能拿引用。这是设计文档 `FnMut(CmuxError) -> bool` 意图的 Rust 落地。
3. **`CMux` 内部把 accept 来源装箱为 `Pin<Box<dyn Stream>>`**。设计文档"全程无装箱"指的是 `MuxListener<IO>`/`MuxConn<IO>` 泛型链条（递归 mux 时 `MuxConn<MuxConn<TcpStream>>` 保持具体类型），每个 mux 内部一次性的来源装箱是实现细节，换来 `CMux<IO>` 单类型参数的简洁 API。
4. **闭包 blanket impl 不带 `Clone` bound**（`impl<F: FnMut(&[u8], bool) -> MatchResult + Send + 'static> Matcher for F`）。`Clone` 约束加在 `route()` 的 `M: Matcher + Clone` 上（对齐设计文档 §4"每连接实例化"），trait 本身不要求——否则 `Box<dyn Matcher>` 无法成为 trait 对象。不要"顺手"把 Clone 加回 trait。

## 全局约定

- 工作目录即仓库根：`~/taosdata/project/rust/cmux`（crate 就建在根目录）。
- 每个任务遵循 TDD：先写失败测试 → 运行确认失败 → 最小实现 → 运行确认通过 → 提交。
- 每次提交前跑 `cargo fmt` 与 `cargo clippy --all-targets -- -D warnings`（若 clippy 报警，修完再提交）。
- 测试命令统一 `cargo test <过滤词>`；"期望：FAIL" 的步骤里，编译错误（如 `cannot find type`）等同测试失败，符合预期。
- 匹配器实现的两条**规范性硬约束**（来自设计文档 §4，写代码前默读一遍）：
  1. `advance()` 必须最大化推进——同一次调用内能判定 Matched/Unmatched 就绝不返回 `NeedMore`；
  2. 有字节上限的匹配器到达上限仍无法判定时必须返回 `Unmatched`，禁止 `NeedMore`。

## 文件结构（最终形态）

```
Cargo.toml                    — crate 元数据、features（tonic）、依赖
LICENSE                       — Apache-2.0（拷贝自 Go 版）
README.md                     — 首页文档（任务 26）
.gitignore
.github/workflows/ci.yml      — fmt / clippy / test 矩阵
scripts/gen_hpack_tables.py   — 从 Go x/net 提取 Huffman 码表，生成 tables.rs（一次性）
src/lib.rs                    — 模块声明 + 公开导出 + crate 级文档
src/error.rs                  — CmuxError、ServerClosed、瞬时错误判定
src/matcher.rs                — MatchResult、Matcher trait、闭包 blanket impl、MatcherExt::or/Or
src/conn.rs                   — MuxConn（回放缓冲 + 底层 IO；feature=tonic 时 Connected impl）
src/listener.rs               — MuxListener（accept() + Stream + 关闭/排空）
src/mux.rs                    — CMux：builder、route、serve、每连接匹配任务、错误汇聚
src/matchers/mod.rs           — 子模块声明与 re-export
src/matchers/any.rs           — Any
src/matchers/prefix.rs        — patricia 树 + Prefix
src/matchers/tls.rs           — Tls、TlsVersion
src/matchers/http1.rs         — Http1Fast、Http1、Http1HeaderField、Http1HeaderFieldPrefix
src/matchers/http2.rs         — Http2、Http2HeaderField 家族（含 SendSettings 变体）
src/http2/mod.rs              — 内部模块声明（pub(crate)）
src/http2/frame.rs            — HTTP/2 帧读取器（帧序校验）
src/http2/hpack/mod.rs        — HPACK 解码器（动态表、字段表示、跨片段 save_buf）
src/http2/hpack/huffman.rs    — Huffman 解码（建树 + 逐位走树 + padding 校验）
src/http2/hpack/tables.rs     — 生成的静态数据：HUFFMAN_CODES/LENGTHS + STATIC_TABLE
tests/support/mod.rs          — 集成测试共用件：h2 帧构造、迷你 HPACK 编码、HTTP/1 收发
tests/port_go.rs              — 移植 cmux_test.go 的用例 + 新增 END_HEADERS 兜底用例
tests/tls.rs                  — TestTLS 移植（rcgen + tokio-rustls 真实握手）
tests/ecosystem.rs            — tonic-health + axum 共端口（feature=tonic）
examples/grpc_http.rs         — tonic + axum 共端口示例（required-features tonic）
examples/tls.rs               — TLS/明文共端口示例
examples/recursive.rs         — 递归 mux 示例
benches/matchers.rs           — criterion 留桩（无指标门槛）
```

职责边界：`matcher.rs` 只定义契约与组合器，不含任何协议知识；每个协议匹配器一个文件；`http2/` 内部模块对外不可见（`pub(crate)`）；`mux.rs` 是唯一接触 socket 读写的地方。

## 任务索引

| Chunk | 任务 | 产出 |
|---|---|---|
| 1 基础 | 1-4 | 脚手架+CI、error.rs、matcher.rs、Any |
| 2 字节前缀与 HTTP/1 | 5-8 | patricia/Prefix、Tls、Http1Fast、Http1 与 header 匹配器 |
| 3 HTTP/2 内部（上） | 9-11 | 帧读取器、码表生成、Huffman 解码 |
| 4 HTTP/2 内部（下） | 12-13 | HPACK 解码器（Go 向量）、Http2 匹配器家族 |
| 5 运行时（上） | 14-15 | MuxConn、MuxListener |
| 6 运行时（下） | 16-18 | CMux serve/错误/超时/关闭 |
| 7 移植集成测试 | 19-22 | cmux_test.go 全部用例 + 新增兜底用例 + TLS |
| 8 生态与发布 | 23-26 | tonic-health+axum 测试、示例、bench 桩、文档与发布检查 |

---

## Chunk 1: 基础设施与匹配内核契约

### Task 1: crate 脚手架 + CI

**Files:**
- Create: `Cargo.toml`
- Create: `src/lib.rs`
- Create: `.gitignore`
- Create: `LICENSE`
- Create: `.github/workflows/ci.yml`

- [ ] **Step 1: 创建 Cargo.toml**

```toml
[package]
name = "tokio-cmux"
version = "0.1.0"
edition = "2021"
license = "Apache-2.0"
description = "Connection multiplexer for Tokio: sniff the first bytes of each connection and route gRPC, HTTP/1, HTTP/2, TLS servers on one port. A port of soheilhy/cmux."
repository = "https://github.com/taosdata/tokio-cmux"
keywords = ["tokio", "multiplexer", "grpc", "http2", "listener"]
categories = ["network-programming", "asynchronous"]

[features]
default = []
tonic = ["dep:tonic"]

[dependencies]
tokio = { version = "1", features = ["net", "io-util", "sync", "rt", "time", "macros"] }
bytes = "1"
httparse = "1"
tokio-util = "0.7"
futures-core = "0.3"
tonic = { version = "0.14", optional = true, default-features = false, features = ["server"] }

[target.'cfg(unix)'.dependencies]
libc = "0.2"

[dev-dependencies]
tokio = { version = "1", features = ["full"] }
tokio-stream = "0.1"
tonic = "0.14"
tonic-health = "0.14"
axum = "0.8"
tokio-rustls = "0.26"
rcgen = "0.14"
criterion = "0.8"

[[example]]
name = "grpc_http"
required-features = ["tonic"]

[[bench]]
name = "matchers"
harness = false
```

- [ ] **Step 2: 创建 src/lib.rs（空壳）**

```rust
//! tokio-cmux: connection multiplexing for Tokio.
//!
//! Sniffs the first bytes of each accepted connection (without consuming
//! them) and routes it to one of several virtual listeners, so gRPC,
//! HTTP/1, HTTP/2 and TLS servers can share a single port.
//!
//! Port of the Go library [soheilhy/cmux](https://github.com/soheilhy/cmux).
```

- [ ] **Step 3: 创建 .gitignore**

```
/target
```

（Cargo.lock 提交入库，不忽略。）

- [ ] **Step 4: 拷贝许可**

```bash
cp ~/taosdata/project/go/src/cmux/LICENSE LICENSE
```

- [ ] **Step 5: 创建 benches 与 examples 占位**

`[[bench]]` 与 `[[example]]` 已在 Cargo.toml 显式声明，目标文件缺失会让**所有** cargo 命令在解析清单时就报错，必须先放最小可编译桩（任务 24/25 再充实）：

```rust
// benches/matchers.rs
use criterion::{criterion_group, criterion_main, Criterion};

fn noop(_c: &mut Criterion) {}

criterion_group!(benches, noop);
criterion_main!(benches);
```

```rust
// examples/grpc_http.rs — 占位，任务 24 替换为真实示例。
fn main() {}
```

- [ ] **Step 6: 创建 .github/workflows/ci.yml**

```yaml
name: CI
on:
  push:
    branches: [main]
  pull_request:

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with:
          components: rustfmt, clippy
      - run: cargo fmt --check
      - run: cargo clippy --all-targets --all-features -- -D warnings
      - run: cargo test
      - run: cargo test --features tonic
      - run: cargo check --benches --examples --all-features
```

- [ ] **Step 7: 验证可构建**

Run: `cargo build && cargo test`
期望：编译通过，无测试失败（各 target 均 `running 0 tests`）。

- [ ] **Step 8: 提交**

```bash
git add Cargo.toml Cargo.lock src/lib.rs .gitignore LICENSE .github benches examples
git commit -m "chore: scaffold tokio-cmux crate with CI"
```

### Task 2: error.rs — 错误类型与瞬时判定

**Files:**
- Create: `src/error.rs`
- Modify: `src/lib.rs`（加 `mod error;` 与导出）

- [ ] **Step 1: 写失败测试（附在 error.rs 底部）**

先创建 `src/error.rs`，只放测试模块（类型未定义，编译失败即"测试失败"）：

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn server_closed_downcast() {
        let err = server_closed_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }

    #[test]
    fn transient_kinds() {
        for kind in [
            io::ErrorKind::WouldBlock,
            io::ErrorKind::TimedOut,
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::Interrupted,
        ] {
            assert!(is_transient_accept(&io::Error::from(kind)), "{kind:?}");
        }
        assert!(!is_transient_accept(&io::Error::from(io::ErrorKind::PermissionDenied)));
    }

    #[cfg(unix)]
    #[test]
    fn emfile_enfile_are_transient() {
        assert!(is_transient_accept(&io::Error::from_raw_os_error(libc::EMFILE)));
        assert!(is_transient_accept(&io::Error::from_raw_os_error(libc::ENFILE)));
    }

    #[test]
    fn error_display() {
        let e = CmuxError::NotMatched { peer_addr: None };
        assert!(e.to_string().contains("not matched"));
    }
}
```

在 `src/lib.rs` 追加：

```rust
mod error;

pub use error::{CmuxError, ServerClosed};
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test error::`
期望：FAIL（`cannot find function server_closed_err` 等编译错误）。

- [ ] **Step 3: 实现（error.rs 顶部，测试模块之上）**

```rust
use std::fmt;
use std::io;
use std::net::SocketAddr;

/// Errors surfaced to the [`on_error`](crate::CMux::on_error) handler and
/// returned by [`serve`](crate::CMux::serve).
#[derive(Debug)]
pub enum CmuxError {
    /// Accepting a connection from the root listener failed.
    Accept(io::Error),
    /// A connection was not matched by any registered route and was closed.
    NotMatched {
        /// Peer address, when the underlying IO exposes one (TCP entry point).
        peer_addr: Option<SocketAddr>,
    },
    /// Reading from or writing to a connection failed during the sniffing
    /// phase. Only that connection is affected.
    Sniff(io::Error),
}

impl fmt::Display for CmuxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CmuxError::Accept(e) => write!(f, "cmux: accept failed: {e}"),
            CmuxError::NotMatched { peer_addr: Some(p) } => {
                write!(f, "cmux: connection from {p} not matched by any matcher")
            }
            CmuxError::NotMatched { peer_addr: None } => {
                write!(f, "cmux: connection not matched by any matcher")
            }
            CmuxError::Sniff(e) => write!(f, "cmux: sniff failed: {e}"),
        }
    }
}

impl std::error::Error for CmuxError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CmuxError::Accept(e) | CmuxError::Sniff(e) => Some(e),
            CmuxError::NotMatched { .. } => None,
        }
    }
}

/// Marker error carried inside the `io::Error` returned by
/// [`MuxListener::accept`](crate::MuxListener::accept) after the mux is
/// closed. Identify it with `err.get_ref().unwrap().is::<ServerClosed>()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerClosed;

impl fmt::Display for ServerClosed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("cmux: server closed")
    }
}

impl std::error::Error for ServerClosed {}

pub(crate) fn server_closed_err() -> io::Error {
    // io::Error::other 而非 new(ErrorKind::Other, ..)：clippy::io_other_error。
    io::Error::other(ServerClosed)
}

/// Go 的 `net.Error.Temporary()` 对齐判定：ErrorKind 白名单之外，还必须
/// 经 raw_os_error 识别 EMFILE/ENFILE（fd 耗尽），否则 fd 耗尽时 serve 退出
/// 而 Go 继续服务（设计文档 §4 明确要求）。
pub(crate) fn is_transient_accept(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    ) || is_fd_exhaustion(e)
}

#[cfg(unix)]
fn is_fd_exhaustion(e: &io::Error) -> bool {
    matches!(e.raw_os_error(), Some(code) if code == libc::EMFILE || code == libc::ENFILE)
}

#[cfg(windows)]
fn is_fd_exhaustion(e: &io::Error) -> bool {
    // WSAEMFILE
    e.raw_os_error() == Some(10024)
}

#[cfg(not(any(unix, windows)))]
fn is_fd_exhaustion(_e: &io::Error) -> bool {
    false
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test error::`
期望：PASS（unix/macOS 上 4 个测试，其它平台 3 个）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/error.rs src/lib.rs
git commit -m "feat: CmuxError, ServerClosed and transient-error classification"
```

### Task 3: matcher.rs — Matcher trait、闭包 impl、or 组合器

**Files:**
- Create: `src/matcher.rs`
- Modify: `src/lib.rs`

- [ ] **Step 1: 写失败测试**

创建 `src/matcher.rs`，底部测试模块。重点覆盖设计文档 §4 对 `or()` 的语义定义：先把 m1 驱动到终态（NeedMore/emit 原样外传），m1 Unmatched 后**同一次调用内**立即咨询 m2（最大化推进契约）。

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    /// 闭包匹配器可直接当 Matcher 用。
    #[test]
    fn closure_is_matcher() {
        let mut m = |data: &[u8], _eof: bool| {
            if data.len() >= 3 {
                MatchResult::Matched
            } else {
                MatchResult::NeedMore { emit: None }
            }
        };
        assert_eq!(m.advance(b"ab", false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(b"abc", false), MatchResult::Matched);
    }

    /// dyn Matcher 对象安全（mux 内部按 Box<dyn Matcher> 持有）。
    #[test]
    fn object_safe() {
        let mut boxed: Box<dyn Matcher> =
            Box::new(|_: &[u8], _: bool| MatchResult::Matched);
        assert_eq!(boxed.advance(b"", false), MatchResult::Matched);
    }

    /// or(): m1 未终态期间 m2 绝不被咨询；m1 的 NeedMore/emit 原样外传。
    #[test]
    fn or_drives_first_to_terminal_state_first() {
        let first = |data: &[u8], _eof: bool| {
            if data.len() < 2 {
                MatchResult::NeedMore { emit: Some(Bytes::from_static(b"S")) }
            } else {
                MatchResult::Unmatched
            }
        };
        // 若 m2 在 m1 终态前被咨询，m2 会先 Matched，测试即失败。
        let second = |_: &[u8], _: bool| MatchResult::Matched;
        let mut or = first.or(second);

        assert_eq!(
            or.advance(b"a", false),
            MatchResult::NeedMore { emit: Some(Bytes::from_static(b"S")) }
        );
        // m1 在本次调用内 Unmatched → 同一次调用内立刻轮到 m2 → Matched。
        assert_eq!(or.advance(b"ab", false), MatchResult::Matched);
    }

    /// or(): m1 一旦 Unmatched，后续调用只走 m2（不再重放 m1）。
    #[test]
    fn or_sticks_to_second_after_first_unmatches() {
        let mut first_calls = 0usize;
        let mut or = Or::new(
            move |_: &[u8], _: bool| {
                first_calls += 1;
                assert_eq!(first_calls, 1, "m1 must not be consulted again");
                MatchResult::Unmatched
            },
            |data: &[u8], _: bool| {
                if data.len() < 2 {
                    MatchResult::NeedMore { emit: None }
                } else {
                    MatchResult::Matched
                }
            },
        );
        assert_eq!(or.advance(b"a", false), MatchResult::NeedMore { emit: None });
        assert_eq!(or.advance(b"ab", false), MatchResult::Matched);
    }

    /// or() 链：Go TestMultipleMatchers 语义（unmatch, match, unmatch）。
    #[test]
    fn or_chain_three() {
        let unmatch = |_: &[u8], _: bool| MatchResult::Unmatched;
        let matched = |_: &[u8], _: bool| MatchResult::Matched;
        let unmatch2 = |_: &[u8], _: bool| MatchResult::Unmatched;
        let mut m = unmatch.or(matched).or(unmatch2);
        assert_eq!(m.advance(b"x", false), MatchResult::Matched);
    }
}
```

在 `src/lib.rs` 追加：

```rust
mod matcher;

pub use matcher::{MatchResult, Matcher, MatcherExt, Or};
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test matcher::`
期望：FAIL（编译错误：`MatchResult` 未定义）。

- [ ] **Step 3: 实现**

```rust
use bytes::Bytes;

/// Outcome of feeding sniffed bytes to a [`Matcher`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MatchResult {
    /// The connection belongs to this route.
    Matched,
    /// The connection does not belong to this route; try the next one.
    Unmatched,
    /// Cannot decide with the bytes seen so far.
    NeedMore {
        /// Bytes the mux must write back to the client before waiting for
        /// more data (HTTP/2 server SETTINGS handshake). `None` for the
        /// common case.
        emit: Option<Bytes>,
    },
}

/// A sans-io protocol matcher: a synchronous state machine that never
/// touches the socket.
///
/// # Contract（规范性要求，实现新匹配器前必读）
///
/// - `data` is the **entire** accumulated sniff buffer so far (not a
///   delta), and it is append-only across calls for one connection.
/// - `advance` MUST make maximal progress: return
///   [`MatchResult::NeedMore`] **only if** the decision truly cannot be
///   made from `data`. The mux blocks waiting for new socket bytes after
///   `NeedMore`; with no sniff timeout configured (the default) a lazy
///   matcher hangs the connection forever.
/// - A matcher with an inherent byte cap MUST return `Unmatched` (never
///   `NeedMore`) once the cap is reached without a decision.
/// - `eof == true` means no more data will arrive (peer closed or sniff
///   timeout fired): decide from what you have; if undecidable, return
///   `Unmatched`.
pub trait Matcher: Send + 'static {
    /// Feed the accumulated buffer, get a three-state verdict.
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult;
}

impl<F> Matcher for F
where
    F: FnMut(&[u8], bool) -> MatchResult + Send + 'static,
{
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self(data, eof)
    }
}

/// Combinator extension: OR-composition mirroring Go's variadic
/// `Match(m1, m2, ...)`.
pub trait MatcherExt: Matcher + Sized {
    /// Try `self` first; only if it reaches `Unmatched` is `other`
    /// consulted (on the same accumulated buffer, in the same call —
    /// maximal progress). `NeedMore`/`emit` from the active matcher pass
    /// through untouched.
    fn or<B: Matcher>(self, other: B) -> Or<Self, B> {
        Or::new(self, other)
    }
}

impl<M: Matcher + Sized> MatcherExt for M {}

/// See [`MatcherExt::or`].
#[derive(Debug, Clone)]
pub struct Or<A, B> {
    a: A,
    b: B,
    on_b: bool,
}

impl<A: Matcher, B: Matcher> Or<A, B> {
    /// Compose two matchers; `a` has priority.
    pub fn new(a: A, b: B) -> Self {
        Or { a, b, on_b: false }
    }
}

impl<A: Matcher, B: Matcher> Matcher for Or<A, B> {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        if !self.on_b {
            match self.a.advance(data, eof) {
                MatchResult::Unmatched => self.on_b = true,
                other => return other,
            }
        }
        self.b.advance(data, eof)
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test matcher::`
期望：PASS（5 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/matcher.rs src/lib.rs
git commit -m "feat: Matcher trait, MatchResult, closure impl and or() combinator"
```

### Task 4: matchers/any.rs — Any

**Files:**
- Create: `src/matchers/mod.rs`
- Create: `src/matchers/any.rs`
- Modify: `src/lib.rs`

- [ ] **Step 1: 写失败测试**

`src/matchers/any.rs`：

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    #[test]
    fn any_always_matches() {
        let mut m = Any;
        assert_eq!(m.advance(b"", false), MatchResult::Matched);
        assert_eq!(m.advance(b"whatever", true), MatchResult::Matched);
    }
}
```

`src/matchers/mod.rs`：

```rust
mod any;

pub use any::Any;
```

`src/lib.rs` 追加：

```rust
pub mod matchers;

pub use matchers::Any;
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test any_always`
期望：FAIL（`Any` 未定义）。

- [ ] **Step 3: 实现（any.rs 顶部）**

```rust
use crate::matcher::{MatchResult, Matcher};

/// Matches any connection unconditionally. Register it **last** — routes
/// are tried in registration order and `Any` swallows everything.
#[derive(Debug, Clone, Copy, Default)]
pub struct Any;

impl Matcher for Any {
    fn advance(&mut self, _data: &[u8], _eof: bool) -> MatchResult {
        MatchResult::Matched
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test any_always`
期望：PASS。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/matchers src/lib.rs
git commit -m "feat: Any matcher"
```

---

## Chunk 2: 字节前缀匹配器与 HTTP/1 匹配器

### Task 5: matchers/prefix.rs — patricia 树 + Prefix

移植 `~/taosdata/project/go/src/cmux/patricia.go`（`newNode`/`splitPrefix`/`match` 的结构照搬），把 Go 的两态 `match(b, prefix bool) bool` 改造为三态 `lookup`：字节不足且到目前为止一致 → `NeedMore`。

**Files:**
- Create: `src/matchers/prefix.rs`
- Modify: `src/matchers/mod.rs`、`src/lib.rs`

- [ ] **Step 1: 写失败测试**

测试分两层：(a) 移植 `patricia_test.go` 三个用例（`testPTree` 的断言逐条翻译到三态语义）；(b) `Prefix` 匹配器的增量/eof/上限行为。

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    /// 移植 Go testPTree：对每个注册串 s 断言
    ///   match(s) 命中、matchPrefix(s+s) 命中、match(s+s) 不命中，
    /// 以及 s[:len-1]、s+"$" 的防越界探测。
    /// Go 两态 false 在三态下细分为 NoMatch 或 NeedMore，逐条对应：
    ///   - match(s+s)==false     → 确定性 NoMatch（多出的字节压死精确匹配）
    ///   - match/matchPrefix(s[:len-1]) → 只要不是 Match 即可（Go 只防 panic）
    fn assert_ptree(patterns: &[&str]) {
        let tree = PtNode::build(patterns.iter().map(|s| s.as_bytes().to_vec()).collect());
        for s in patterns {
            let b = s.as_bytes();
            let doubled = [b, b].concat();
            assert_eq!(tree.lookup(b, false), PtOutcome::Match, "match({s})");
            assert_eq!(tree.lookup(&doubled, true), PtOutcome::Match, "matchPrefix({s}{s})");
            assert_ne!(tree.lookup(&doubled, false), PtOutcome::Match, "match({s}{s})");
            let trunc = &b[..b.len() - 1];
            // 防越界/off-by-one 探测（对齐 Go：只求不 panic，不断言结果——
            // 重叠模式集里 trunc 可能本身就是注册模式，Match 反而正确）。
            let _ = tree.lookup(trunc, true);
            let _ = tree.lookup(trunc, false);
            let with_tail = [b, b"$".as_slice()].concat();
            assert_eq!(tree.lookup(&with_tail, true), PtOutcome::Match, "matchPrefix({s}$)");
            assert_ne!(tree.lookup(&with_tail, false), PtOutcome::Match, "match({s}$)");
        }
    }

    #[test]
    fn patricia_one_prefix() {
        assert_ptree(&["prefix"]);
    }

    #[test]
    fn patricia_non_overlapping() {
        assert_ptree(&["foo", "bar", "dummy"]);
    }

    #[test]
    fn patricia_overlapping() {
        assert_ptree(&["foo", "far", "farther", "boo", "ba", "bar"]);
    }

    /// 字节逐个到达：部分一致 → NeedMore；完整命中 → Matched。
    #[test]
    fn prefix_incremental() {
        let mut m = Prefix::new(["GET", "POST"]);
        assert_eq!(m.advance(b"", false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(b"P", false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(b"PO", false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(b"POST", false), MatchResult::Matched);
    }

    #[test]
    fn prefix_mismatch_is_immediate() {
        let mut m = Prefix::new(["GET"]);
        assert_eq!(m.advance(b"X", false), MatchResult::Unmatched);
    }

    /// eof 时不能再等：部分一致也判 Unmatched（设计文档 §4 超时与 EOF）。
    #[test]
    fn prefix_eof_cuts_needmore() {
        let mut m = Prefix::new(["GET"]);
        assert_eq!(m.advance(b"GE", true), MatchResult::Unmatched);
    }

    /// eof 时已完整命中的仍然 Matched（"能判则判"）。
    #[test]
    fn prefix_eof_still_matches_complete() {
        let mut m = Prefix::new(["GET"]);
        assert_eq!(m.advance(b"GET", true), MatchResult::Matched);
    }

    /// 上限规则：数据长度 ≥ 最长模式仍未判定 → 必须 Unmatched（禁止 NeedMore）。
    /// lookup 到这里天然给出确定结果，此测试是护栏。
    #[test]
    fn prefix_never_needs_more_beyond_longest_pattern() {
        let mut m = Prefix::new(["abc", "abd"]);
        for data in [&b"abe"[..], b"abcz", b"zzzz"] {
            let r = m.advance(data, false);
            assert!(
                !matches!(r, MatchResult::NeedMore { .. }),
                "data={data:?} must be decided, got NeedMore"
            );
        }
    }
}
```

`src/matchers/mod.rs` 追加：

```rust
mod prefix;

pub use prefix::Prefix;
```

`src/lib.rs` 的 `pub use matchers::...` 行扩为：

```rust
pub use matchers::{Any, Prefix};
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test prefix`
期望：FAIL（`PtNode`/`Prefix` 未定义）。

- [ ] **Step 3: 实现**

```rust
use std::collections::HashMap;
use std::sync::Arc;

use crate::matcher::{MatchResult, Matcher};

/// Matches connections whose first bytes start with any of the given
/// patterns. Backed by a patricia tree ported from Go cmux.
#[derive(Debug, Clone)]
pub struct Prefix {
    tree: Arc<PtNode>,
    max_len: usize,
}

impl Prefix {
    /// Build from a non-empty pattern set.
    ///
    /// # Panics
    /// Panics if `patterns` is empty.
    pub fn new<I, P>(patterns: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: AsRef<[u8]>,
    {
        let pats: Vec<Vec<u8>> = patterns.into_iter().map(|p| p.as_ref().to_vec()).collect();
        assert!(!pats.is_empty(), "Prefix::new: empty pattern set");
        let max_len = pats.iter().map(|p| p.len()).max().unwrap_or(0);
        Prefix {
            tree: Arc::new(PtNode::build(pats)),
            max_len,
        }
    }
}

impl Matcher for Prefix {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        match self.tree.lookup(data, true) {
            PtOutcome::Match => MatchResult::Matched,
            PtOutcome::NoMatch => MatchResult::Unmatched,
            PtOutcome::NeedMore => {
                // 上限规则：数据已不短于最长模式却仍未判定不可能发生
                // （lookup 至多看 max_len 字节），双保险防挂起。
                if eof || data.len() >= self.max_len {
                    MatchResult::Unmatched
                } else {
                    MatchResult::NeedMore { emit: None }
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PtOutcome {
    Match,
    NoMatch,
    /// Bytes so far are consistent with some pattern, but more are needed.
    NeedMore,
}

/// Go cmux `ptNode` 的直译（newNode/splitPrefix 结构不变）。
#[derive(Debug)]
pub(crate) struct PtNode {
    prefix: Vec<u8>,
    next: HashMap<u8, PtNode>,
    terminal: bool,
}

impl PtNode {
    pub(crate) fn build(strs: Vec<Vec<u8>>) -> PtNode {
        if strs.is_empty() {
            return PtNode {
                prefix: Vec::new(),
                next: HashMap::new(),
                terminal: true,
            };
        }
        if strs.len() == 1 {
            return PtNode {
                prefix: strs.into_iter().next().unwrap(),
                next: HashMap::new(),
                terminal: true,
            };
        }

        let (prefix, rests) = split_prefix(strs);
        let mut terminal = false;
        let mut groups: HashMap<u8, Vec<Vec<u8>>> = HashMap::new();
        for rest in rests {
            if rest.is_empty() {
                terminal = true;
                continue;
            }
            groups.entry(rest[0]).or_default().push(rest[1..].to_vec());
        }

        let next = groups
            .into_iter()
            .map(|(first, rest_group)| (first, PtNode::build(rest_group)))
            .collect();

        PtNode { prefix, next, terminal }
    }

    /// 三态查找。`prefix_mode=true` 即 Go 的 matchPrefix。
    pub(crate) fn lookup(&self, b: &[u8], prefix_mode: bool) -> PtOutcome {
        let l = self.prefix.len();
        if b.len() < l {
            // 字节不够比完本节点前缀：一致 → NeedMore，否则 NoMatch。
            return if self.prefix[..b.len()] == *b {
                PtOutcome::NeedMore
            } else {
                PtOutcome::NoMatch
            };
        }
        if b[..l] != self.prefix[..] {
            return PtOutcome::NoMatch;
        }
        if self.terminal && (prefix_mode || b.len() == l) {
            return PtOutcome::Match;
        }
        if b.len() == l {
            // 本节点字节耗尽且未终结：有子树才可能靠更多字节判定。
            return if self.next.is_empty() {
                PtOutcome::NoMatch
            } else {
                PtOutcome::NeedMore
            };
        }
        match self.next.get(&b[l]) {
            None => PtOutcome::NoMatch,
            Some(child) => child.lookup(&b[l + 1..], prefix_mode),
        }
    }
}

/// Go splitPrefix 直译：求所有串的最长公共前缀并剥掉。
fn split_prefix(bss: Vec<Vec<u8>>) -> (Vec<u8>, Vec<Vec<u8>>) {
    if bss.is_empty() || bss[0].is_empty() {
        return (Vec::new(), bss);
    }
    if bss.len() == 1 {
        return (bss.into_iter().next().unwrap(), vec![Vec::new()]);
    }

    let mut prefix = Vec::new();
    'outer: for i in 0.. {
        let Some(&cur) = bss[0].get(i) else { break };
        for b in &bss[1..] {
            if b.get(i) != Some(&cur) {
                break 'outer;
            }
        }
        prefix.push(cur);
    }

    let rest = bss
        .into_iter()
        .map(|b| b[prefix.len()..].to_vec())
        .collect();
    (prefix, rest)
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test prefix`
期望：PASS（8 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/matchers/prefix.rs src/matchers/mod.rs src/lib.rs
git commit -m "feat: patricia tree and Prefix matcher"
```

### Task 6: matchers/tls.rs — Tls / TlsVersion

**Files:**
- Create: `src/matchers/tls.rs`
- Modify: `src/matchers/mod.rs`、`src/lib.rs`

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    #[test]
    fn matches_default_versions() {
        // record 层 legacy 版本：SSL3.0=0x0300 … TLS1.2=0x0303。
        for minor in 0u8..=3 {
            let mut m = Tls::new();
            assert_eq!(
                m.advance(&[0x16, 0x03, minor], false),
                MatchResult::Matched,
                "0x03{minor:02x}"
            );
        }
    }

    /// TLS1.3 ClientHello 的 record 版本恒为 0x0301/0x0303（RFC 8446），
    /// 默认集因此天然覆盖 1.3——这里断言的正是这两个字节序列命中。
    #[test]
    fn tls13_client_hello_record_versions_hit_default_set() {
        for minor in [0x01u8, 0x03] {
            let mut m = Tls::new();
            assert_eq!(m.advance(&[0x16, 0x03, minor], false), MatchResult::Matched);
        }
    }

    #[test]
    fn version_whitelist_narrows() {
        let mut m = Tls::versions([TlsVersion::Tls12]);
        assert_eq!(m.advance(&[0x16, 0x03, 0x03], false), MatchResult::Matched);
        let mut m = Tls::versions([TlsVersion::Tls11]);
        assert_eq!(m.advance(&[0x16, 0x03, 0x03], false), MatchResult::Unmatched);
    }

    #[test]
    fn non_tls_unmatched_immediately() {
        let mut m = Tls::new();
        assert_eq!(m.advance(b"GET", false), MatchResult::Unmatched);
    }

    #[test]
    fn incremental_needmore() {
        let mut m = Tls::new();
        assert_eq!(m.advance(&[0x16], false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(&[0x16, 0x03], false), MatchResult::NeedMore { emit: None });
    }
}
```

`src/matchers/mod.rs` 追加 `mod tls; pub use tls::{Tls, TlsVersion};`，`src/lib.rs` 导出扩为 `pub use matchers::{Any, Prefix, Tls, TlsVersion};`。

- [ ] **Step 2: 运行确认失败**

Run: `cargo test tls`
期望：FAIL（`Tls` 未定义）。

- [ ] **Step 3: 实现**

```rust
use crate::matcher::{MatchResult, Matcher};
use crate::matchers::Prefix;

/// TLS record-layer legacy versions usable in [`Tls::versions`].
///
/// **There is deliberately no `Tls13` variant.** The version here is the
/// record layer's *legacy* version, not the negotiated one: a TLS 1.3
/// ClientHello always carries 0x0301 or 0x0303 (RFC 8446), so the default
/// set already covers TLS 1.3, and a hypothetical 0x0304 prefix would
/// never match any real handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsVersion {
    /// SSL 3.0 (0x0300)
    Ssl30,
    /// TLS 1.0 (0x0301)
    Tls10,
    /// TLS 1.1 (0x0302)
    Tls11,
    /// TLS 1.2 (0x0303)
    Tls12,
}

impl TlsVersion {
    fn record_prefix(self) -> [u8; 3] {
        let minor = match self {
            TlsVersion::Ssl30 => 0x00,
            TlsVersion::Tls10 => 0x01,
            TlsVersion::Tls11 => 0x02,
            TlsVersion::Tls12 => 0x03,
        };
        // 0x16 = handshake record
        [0x16, 0x03, minor]
    }
}

/// Matches TLS handshakes by their 3-byte record prefix
/// `0x16, major, minor`.
///
/// **Warning:** narrowing with [`Tls::versions`] (e.g. `[Tls12]`) does
/// NOT keep TLS 1.3 clients out — their ClientHello records claim
/// 0x0301/0x0303 at this layer. Version negotiation belongs to your TLS
/// library, not to this matcher.
#[derive(Debug, Clone)]
pub struct Tls {
    inner: Prefix,
}

impl Tls {
    /// Match the default version set SSL3.0–TLS1.2 (which, at the record
    /// layer, also covers TLS 1.3 ClientHellos).
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Tls::versions([
            TlsVersion::Ssl30,
            TlsVersion::Tls10,
            TlsVersion::Tls11,
            TlsVersion::Tls12,
        ])
    }

    /// Match only the given record-layer versions. Read the type-level
    /// warning before narrowing.
    pub fn versions<I: IntoIterator<Item = TlsVersion>>(versions: I) -> Self {
        let prefixes: Vec<[u8; 3]> = versions.into_iter().map(TlsVersion::record_prefix).collect();
        assert!(!prefixes.is_empty(), "Tls::versions: empty version set");
        Tls {
            inner: Prefix::new(prefixes),
        }
    }
}

impl Matcher for Tls {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.inner.advance(data, eof)
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test tls`
期望：PASS（5 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/matchers/tls.rs src/matchers/mod.rs src/lib.rs
git commit -m "feat: Tls matcher with record-layer version whitelist"
```

### Task 7: matchers/http1.rs（上）— Http1Fast

**Files:**
- Create: `src/matchers/http1.rs`
- Modify: `src/matchers/mod.rs`、`src/lib.rs`

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    #[test]
    fn http1fast_matches_all_default_methods() {
        for method in ["OPTIONS", "GET", "HEAD", "POST", "PUT", "DELETE", "TRACE", "CONNECT"] {
            let mut m = Http1Fast::new();
            let req = format!("{method} / HTTP/1.1\r\n\r\n");
            assert_eq!(m.advance(req.as_bytes(), false), MatchResult::Matched, "{method}");
        }
    }

    #[test]
    fn http1fast_rejects_non_http() {
        let mut m = Http1Fast::new();
        assert_eq!(m.advance(&[0x16, 0x03, 0x01], false), MatchResult::Unmatched);
    }

    #[test]
    fn http1fast_extra_methods() {
        let mut m = Http1Fast::with_extra_methods(["PATCH"]);
        assert_eq!(m.advance(b"PATCH / HTTP/1.1\r\n", false), MatchResult::Matched);
        // 默认方法仍然有效。
        let mut m = Http1Fast::with_extra_methods(["PATCH"]);
        assert_eq!(m.advance(b"GET / HTTP/1.1\r\n", false), MatchResult::Matched);
    }

    #[test]
    fn http1fast_incremental() {
        let mut m = Http1Fast::new();
        assert_eq!(m.advance(b"PO", false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(b"POST", false), MatchResult::Matched);
    }
}
```

`src/matchers/mod.rs` 追加 `mod http1; pub use http1::Http1Fast;`，`lib.rs` 导出同步扩充。

- [ ] **Step 2: 运行确认失败**

Run: `cargo test http1fast`
期望：FAIL。

- [ ] **Step 3: 实现（http1.rs 顶部）**

```rust
use crate::matcher::{MatchResult, Matcher};
use crate::matchers::Prefix;

const DEFAULT_HTTP_METHODS: [&str; 8] = [
    "OPTIONS", "GET", "HEAD", "POST", "PUT", "DELETE", "TRACE", "CONNECT",
];

/// Optimistic HTTP/1 matcher: only checks that the connection starts with
/// a known HTTP method name (Go `HTTP1Fast`). A match does NOT guarantee a
/// valid HTTP request — use [`Http1`] for a slower, stricter check.
#[derive(Debug, Clone)]
pub struct Http1Fast {
    inner: Prefix,
}

impl Http1Fast {
    /// Match the eight standard HTTP method names.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Http1Fast {
            inner: Prefix::new(DEFAULT_HTTP_METHODS),
        }
    }

    /// Standard methods plus custom ones (e.g. `"PATCH"`).
    pub fn with_extra_methods<I, S>(extra: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let methods: Vec<Vec<u8>> = DEFAULT_HTTP_METHODS
            .iter()
            .map(|m| m.as_bytes().to_vec())
            .chain(extra.into_iter().map(|m| m.as_ref().as_bytes().to_vec()))
            .collect();
        Http1Fast {
            inner: Prefix::new(methods),
        }
    }
}

impl Matcher for Http1Fast {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.inner.advance(data, eof)
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test http1fast`
期望：PASS（4 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/matchers/http1.rs src/matchers/mod.rs src/lib.rs
git commit -m "feat: Http1Fast matcher"
```

### Task 8: matchers/http1.rs（下）— Http1、Http1HeaderField、Http1HeaderFieldPrefix

行为对齐设计文档 §5 表格：`Http1` 只验请求行、上限 4096（`maxHTTPRead` 仅作用于它）；header 匹配器解析完整请求头、上限 1 MiB（有意的安全界）、Go `Header.Get` 语义（只取第一个重复值、OWS 修剪、名字 ASCII 不区分大小写）、Host 当普通 header（有意差异）。

**Files:**
- Modify: `src/matchers/http1.rs`（追加）
- Modify: `src/matchers/mod.rs`、`src/lib.rs`

- [ ] **Step 1: 写失败测试（追加进 http1.rs 的 tests 模块）**

```rust
    // ---- Http1 ----

    #[test]
    fn http1_matches_after_request_line() {
        let mut m = Http1::new();
        // 请求行完整（含 CRLF）即可判定，无需等 header 结束。
        assert_eq!(m.advance(b"GET /index HTTP/1.1\r\n", false), MatchResult::Matched);
    }

    #[test]
    fn http1_rejects_garbage() {
        let mut m = Http1::new();
        assert_eq!(m.advance(&[0x16, 0x03, 0x01, 0x00], false), MatchResult::Unmatched);
    }

    #[test]
    fn http1_incremental_then_match() {
        let mut m = Http1::new();
        assert_eq!(m.advance(b"GET / HT", false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(b"GET / HTTP/1.1\r\n", false), MatchResult::Matched);
    }

    /// 上限规则：4096 字节内请求行没结束 → Unmatched（对齐 Go LimitedReader 截断）。
    #[test]
    fn http1_line_cap_4096() {
        let mut m = Http1::new();
        let long = [b"GET /".as_slice(), &vec![b'a'; 5000]].concat();
        assert_eq!(m.advance(&long, false), MatchResult::Unmatched);
    }

    #[test]
    fn http1_eof_before_line_end() {
        let mut m = Http1::new();
        assert_eq!(m.advance(b"GET / HTTP/1.", true), MatchResult::Unmatched);
    }

    // ---- Http1HeaderField / Prefix ----

    const REQ: &[u8] =
        b"GET / HTTP/1.1\r\nHost: example.com\r\nX-Tenant:  staging \r\nX-Tenant: prod\r\n\r\n";

    #[test]
    fn header_field_exact_match_with_ows_trim() {
        // 值带前后空白，须修剪后比较（OWS trim）。
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
    }

    /// Go Header.Get 语义：重复 header 只看第一个值。
    #[test]
    fn header_field_uses_first_value_only() {
        let mut m = Http1HeaderField::new("X-Tenant", "prod");
        assert_eq!(m.advance(REQ, false), MatchResult::Unmatched);
    }

    /// header 名 ASCII 不区分大小写。
    #[test]
    fn header_field_name_case_insensitive() {
        let mut m = Http1HeaderField::new("x-tenant", "staging");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
    }

    /// 有意差异：Go 的 ReadRequest 把 Host 从 Header 里删了导致永不命中；
    /// 本实现把 Host 当普通 header。
    #[test]
    fn header_field_host_is_visible() {
        let mut m = Http1HeaderField::new("Host", "example.com");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
    }

    #[test]
    fn header_field_absent_name_unmatched() {
        let mut m = Http1HeaderField::new("X-Missing", "1");
        assert_eq!(m.advance(REQ, false), MatchResult::Unmatched);
    }

    #[test]
    fn header_field_prefix_variant() {
        let mut m = Http1HeaderFieldPrefix::new("X-Tenant", "stag");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
        let mut m = Http1HeaderFieldPrefix::new("X-Tenant", "prod");
        assert_eq!(m.advance(REQ, false), MatchResult::Unmatched);
    }

    /// 头没读完 → NeedMore；到 1 MiB 上限仍没完 → Unmatched。
    /// 少 header 数（<128）× 大 value：确保走的是字节上限分支
    /// 而非 TooManyHeaders（那是下一个测试）。
    #[test]
    fn header_field_incremental_and_cap() {
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        assert_eq!(
            m.advance(b"GET / HTTP/1.1\r\nX-Ten", false),
            MatchResult::NeedMore { emit: None }
        );

        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        let mut huge = b"GET / HTTP/1.1\r\n".to_vec();
        let big_line = [b"X-Filler: ".as_slice(), &vec![b'a'; 20_000], b"\r\n"].concat();
        for _ in 0..60 {
            huge.extend_from_slice(&big_line); // 60 × ~20KB ≈ 1.2 MiB，无终结空行
        }
        assert!(huge.len() > MAX_HTTP1_HEADER_READ);
        assert_eq!(m.advance(&huge, false), MatchResult::Unmatched);
    }

    /// 超过 128 个 header → TooManyHeaders → Unmatched
    /// （有意差异：Go 无 header 数上限）。
    #[test]
    fn header_field_too_many_headers_unmatched() {
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        let mut req = b"GET / HTTP/1.1\r\n".to_vec();
        for i in 0..200 {
            req.extend_from_slice(format!("X-H{i}: v\r\n").as_bytes());
        }
        req.extend_from_slice(b"\r\n");
        assert_eq!(m.advance(&req, false), MatchResult::Unmatched);
    }

    #[test]
    fn header_field_eof_before_headers_end() {
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        assert_eq!(m.advance(b"GET / HTTP/1.1\r\nX-Tenant: staging\r\n", true), MatchResult::Unmatched);
    }
```

`mod.rs`/`lib.rs` 导出追加 `Http1, Http1HeaderField, Http1HeaderFieldPrefix`。

- [ ] **Step 2: 运行确认失败**

Run: `cargo test http1 -- --skip http1fast`
期望：FAIL。

- [ ] **Step 3: 实现（追加进 http1.rs）**

```rust
/// Go `maxHTTPRead`——只作用于 `Http1`，不要套用到别的匹配器。
const MAX_HTTP1_LINE: usize = 4096;
/// header 匹配器的安全上限（有意差异：Go 走 http.ReadRequest 实际无上限）。
const MAX_HTTP1_HEADER_READ: usize = 1 << 20;
/// httparse 单次解析的 header 槽位。超出判 Unmatched（有意差异，Go 无上限）。
const MAX_HEADERS: usize = 128;

/// Strict HTTP/1 matcher: parses the request line (via `httparse`) within
/// the first 4096 bytes. Reaching the cap or EOF without a complete
/// request line means `Unmatched`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Http1;

impl Http1 {
    /// New strict HTTP/1 matcher.
    pub fn new() -> Self {
        Http1
    }
}

impl Matcher for Http1 {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        let window = &data[..data.len().min(MAX_HTTP1_LINE)];
        // 对齐 Go HTTP1()：只看第一行（ReadLine + parseRequestLine）。
        // 不能在行结束前用 httparse 的 version 判 Matched——httparse 在
        // "GET / HTTP/1.1"（无 CRLF）时就填 version，若下一字节是 'X'
        // 则整行非法，判定会随包边界摇摆。
        match window.iter().position(|&b| b == b'\n') {
            None => {
                // 行未结束：先预检已有前缀——httparse 的 Err 是单调的
                // （前缀非法则任何延长都非法），可提前 Unmatched
                // （最大化推进契约）。行内无 header，1 个槽位足够。
                let mut headers = [httparse::EMPTY_HEADER; 1];
                let mut req = httparse::Request::new(&mut headers);
                if req.parse(window).is_err() {
                    return MatchResult::Unmatched;
                }
                if data.len() >= MAX_HTTP1_LINE || eof {
                    MatchResult::Unmatched
                } else {
                    MatchResult::NeedMore { emit: None }
                }
            }
            Some(nl) => {
                // 只解析请求行：行 + 合成的空 header 块（行后缓冲里可能
                // 残缺的 header 字节不参与判定——Go 同样只看第一行）。
                let mut line = window[..=nl].to_vec();
                line.extend_from_slice(b"\r\n");
                let mut headers = [httparse::EMPTY_HEADER; 1];
                let mut req = httparse::Request::new(&mut headers);
                match req.parse(&line) {
                    Ok(httparse::Status::Complete(_)) => MatchResult::Matched,
                    _ => MatchResult::Unmatched,
                }
            }
        }
    }
}

/// 共享实现：解析完整请求头后按 Go `Header.Get` 语义比对第一个值。
#[derive(Debug, Clone)]
struct H1Field {
    name: String,
    value: Vec<u8>,
    prefix_cmp: bool,
}

impl H1Field {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        let window = &data[..data.len().min(MAX_HTTP1_HEADER_READ)];
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut req = httparse::Request::new(&mut headers);
        match req.parse(window) {
            Err(_) => MatchResult::Unmatched,
            Ok(httparse::Status::Partial) => {
                if data.len() >= MAX_HTTP1_HEADER_READ || eof {
                    MatchResult::Unmatched
                } else {
                    MatchResult::NeedMore { emit: None }
                }
            }
            Ok(httparse::Status::Complete(_)) => {
                // Header.Get：只取第一个同名 header；名字大小写不敏感。
                let got = req
                    .headers
                    .iter()
                    .find(|h| h.name.eq_ignore_ascii_case(&self.name))
                    .map(|h| trim_ows(h.value));
                match got {
                    None => MatchResult::Unmatched,
                    Some(v) => {
                        let hit = if self.prefix_cmp {
                            v.starts_with(&self.value[..])
                        } else {
                            v == &self.value[..]
                        };
                        if hit {
                            MatchResult::Matched
                        } else {
                            MatchResult::Unmatched
                        }
                    }
                }
            }
        }
    }
}

fn trim_ows(mut v: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = v {
        v = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = v {
        v = rest;
    }
    v
}

/// Matches the first HTTP/1 request whose header `name` has exactly
/// `value` (first occurrence only, OWS-trimmed, name case-insensitive —
/// Go `Header.Get` semantics).
///
/// Unlike Go cmux, `Host` is matchable like any other header (the Go
/// behavior — `HTTP1HeaderField("Host", …)` never matching — was an
/// accident of `http.ReadRequest`, not a design intent). Also unlike Go
/// (where `Header.Get` returns `""` for an absent header, so matching an
/// empty value hits requests *without* the header), an absent header
/// here is always `Unmatched`.
#[derive(Debug, Clone)]
pub struct Http1HeaderField(H1Field);

impl Http1HeaderField {
    /// Exact-value matcher for header `name`.
    pub fn new(name: impl Into<String>, value: impl AsRef<[u8]>) -> Self {
        Http1HeaderField(H1Field {
            name: name.into(),
            value: value.as_ref().to_vec(),
            prefix_cmp: false,
        })
    }
}

impl Matcher for Http1HeaderField {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.0.advance(data, eof)
    }
}

/// Like [`Http1HeaderField`] but matches when the value *starts with* the
/// given prefix.
#[derive(Debug, Clone)]
pub struct Http1HeaderFieldPrefix(H1Field);

impl Http1HeaderFieldPrefix {
    /// Value-prefix matcher for header `name`.
    pub fn new(name: impl Into<String>, value_prefix: impl AsRef<[u8]>) -> Self {
        Http1HeaderFieldPrefix(H1Field {
            name: name.into(),
            value: value_prefix.as_ref().to_vec(),
            prefix_cmp: true,
        })
    }
}

impl Matcher for Http1HeaderFieldPrefix {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.0.advance(data, eof)
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test http1`
期望：PASS（本任务 14 个 + Task 7 的 4 个，共 18）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/matchers/http1.rs src/matchers/mod.rs src/lib.rs
git commit -m "feat: Http1 and Http1HeaderField(Prefix) matchers"
```

---

## Chunk 3: HTTP/2 内部模块（上）— 帧读取器与 Huffman

### Task 9: http2/frame.rs — 帧读取器（含帧序校验）

对齐 Go `Framer.checkFrameOrder`（设计文档 §5 规范性要求）：HEADERS 无 `END_HEADERS` 之后只允许同一 stream 的 CONTINUATION；无前导 HEADERS 的 CONTINUATION 非法。其余帧型仅在 header 块之外允许并跳过。帧长上限 16384（Go Framer 默认 maxReadSize），SETTINGS 帧校验 stream=0、长度为 6 的倍数、ACK 必须空载。

**Files:**
- Create: `src/http2/mod.rs`
- Create: `src/http2/frame.rs`
- Modify: `src/lib.rs`（加 `mod http2;`，不导出）

- [ ] **Step 1: 写失败测试**

`src/http2/mod.rs`：

```rust
// http2 内部模块在 Task 13（HTTP/2 匹配器）接入之前，lib 目标里没有
// 消费方，rustc 的 dead_code 会在 `-D warnings` 下拦下提交；临时放行，
// Task 13 接入后删除该 allow。
#[allow(dead_code)]
pub(crate) mod frame;
```

`src/lib.rs` 追加 `mod http2;`。

`src/http2/frame.rs` 底部：

```rust
#[cfg(test)]
mod tests {
    use super::*;

    /// 手工构帧：9 字节头 + 负载。
    fn frame(typ: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len();
        let mut f = vec![
            (len >> 16) as u8,
            (len >> 8) as u8,
            len as u8,
            typ,
            flags,
            (stream_id >> 24) as u8 & 0x7f,
            (stream_id >> 16) as u8,
            (stream_id >> 8) as u8,
            stream_id as u8,
        ];
        f.extend_from_slice(payload);
        f
    }

    #[test]
    fn needs_more_on_partial_header_and_payload() {
        let mut r = FrameReader::default();
        assert!(matches!(r.next_frame(&[0, 0]), FrameOutcome::NeedMore));
        let f = frame(0x4, 0, 0, &[0; 6]);
        assert!(matches!(r.next_frame(&f[..10]), FrameOutcome::NeedMore));
    }

    #[test]
    fn settings_frame_parsed() {
        let mut r = FrameReader::default();
        let f = frame(0x4, 0, 0, &[0, 3, 0, 0, 0, 100]); // 一个 setting
        match r.next_frame(&f) {
            FrameOutcome::Frame { event: FrameEvent::Settings { ack: false }, consumed } => {
                assert_eq!(consumed, f.len());
            }
            other => panic!("{other:?}"),
        }
        let ack = frame(0x4, 0x1, 0, &[]);
        assert!(matches!(
            r.next_frame(&ack),
            FrameOutcome::Frame { event: FrameEvent::Settings { ack: true }, .. }
        ));
    }

    #[test]
    fn settings_validation() {
        // 长度非 6 倍数 / stream != 0 / ACK 带负载 → Invalid。
        let mut r = FrameReader::default();
        assert!(matches!(r.next_frame(&frame(0x4, 0, 0, &[0; 5])), FrameOutcome::Invalid));
        let mut r = FrameReader::default();
        assert!(matches!(r.next_frame(&frame(0x4, 0, 1, &[0; 6])), FrameOutcome::Invalid));
        let mut r = FrameReader::default();
        assert!(matches!(r.next_frame(&frame(0x4, 0x1, 0, &[0; 6])), FrameOutcome::Invalid));
    }

    #[test]
    fn headers_padding_and_priority_stripped() {
        let mut r = FrameReader::default();
        // flags: END_HEADERS|PADDED|PRIORITY = 0x4|0x8|0x20 = 0x2c
        // 负载 = pad_len(1) + priority(5) + fragment + padding
        let mut payload = vec![2u8]; // pad_len = 2
        payload.extend_from_slice(&[0, 0, 0, 0, 0]); // priority
        payload.extend_from_slice(b"FRAG");
        payload.extend_from_slice(&[0, 0]); // padding
        let f = frame(0x1, 0x2c, 1, &payload);
        match r.next_frame(&f) {
            FrameOutcome::Frame {
                event: FrameEvent::HeaderBlock { fragment, end_headers: true },
                consumed,
            } => {
                assert_eq!(fragment, b"FRAG");
                assert_eq!(consumed, f.len());
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn padding_longer_than_payload_invalid() {
        let mut r = FrameReader::default();
        let f = frame(0x1, 0x4 | 0x8, 1, &[200, b'x']); // pad_len=200 > 剩余
        assert!(matches!(r.next_frame(&f), FrameOutcome::Invalid));
    }

    /// 帧序：HEADERS(无 END_HEADERS) 之后只认同 stream 的 CONTINUATION。
    #[test]
    fn frame_order_continuation_rules() {
        // 合法序列：HEADERS(sid=1, 无 END) → CONTINUATION(sid=1, END)。
        let mut r = FrameReader::default();
        let h = frame(0x1, 0, 1, b"AB");
        assert!(matches!(
            r.next_frame(&h),
            FrameOutcome::Frame { event: FrameEvent::HeaderBlock { end_headers: false, .. }, .. }
        ));
        let c = frame(0x9, 0x4, 1, b"CD");
        assert!(matches!(
            r.next_frame(&c),
            FrameOutcome::Frame { event: FrameEvent::HeaderBlock { end_headers: true, .. }, .. }
        ));

        // 块中插入其它帧型 → Invalid。
        let mut r = FrameReader::default();
        r.next_frame(&h);
        assert!(matches!(r.next_frame(&frame(0x4, 0, 0, &[])), FrameOutcome::Invalid));

        // 块中 CONTINUATION 换了 stream → Invalid。
        let mut r = FrameReader::default();
        r.next_frame(&h);
        assert!(matches!(r.next_frame(&frame(0x9, 0x4, 3, b"CD")), FrameOutcome::Invalid));

        // 无前导 HEADERS 的 CONTINUATION → Invalid。
        let mut r = FrameReader::default();
        assert!(matches!(r.next_frame(&frame(0x9, 0x4, 1, b"CD")), FrameOutcome::Invalid));
    }

    /// header 块之外的其它帧型被跳过。
    #[test]
    fn unknown_frames_skipped_outside_header_block() {
        let mut r = FrameReader::default();
        let f = frame(0x6, 0, 0, &[0; 8]); // PING
        assert!(matches!(
            r.next_frame(&f),
            FrameOutcome::Frame { event: FrameEvent::Skipped, .. }
        ));
    }

    #[test]
    fn oversized_frame_invalid() {
        let mut r = FrameReader::default();
        let mut hdr = frame(0x0, 0, 1, &[]);
        hdr[0] = 0x01; // 声明长度 65536+ > 16384
        assert!(matches!(r.next_frame(&hdr), FrameOutcome::Invalid));
    }

    #[test]
    fn headers_stream_zero_invalid() {
        let mut r = FrameReader::default();
        assert!(matches!(r.next_frame(&frame(0x1, 0x4, 0, b"X")), FrameOutcome::Invalid));
    }
}
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test http2::frame`
期望：FAIL（类型未定义）。

- [ ] **Step 3: 实现（frame.rs 顶部）**

```rust
//! 极简 HTTP/2 帧读取器：只为嗅探服务。识别 SETTINGS / HEADERS /
//! CONTINUATION 三种帧型，其余帧仅在 header 块之外允许并跳过负载。
//! 帧序校验对齐 Go `Framer.checkFrameOrder`（规范性要求，缺了会把 Go
//! 判非法的字节流判成 Matched）。

/// SETTINGS_MAX_FRAME_SIZE 初始值，Go Framer 默认 maxReadSize。
pub(crate) const MAX_FRAME_SIZE: usize = 16_384;
const FRAME_HEADER_LEN: usize = 9;

const TYPE_HEADERS: u8 = 0x1;
const TYPE_SETTINGS: u8 = 0x4;
const TYPE_CONTINUATION: u8 = 0x9;

pub(crate) const FLAG_END_HEADERS: u8 = 0x4;
const FLAG_SETTINGS_ACK: u8 = 0x1;
const FLAG_PADDED: u8 = 0x8;
const FLAG_PRIORITY: u8 = 0x20;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FrameEvent<'a> {
    /// 客户端 SETTINGS 帧（SendSettings 变体据此决定是否回写）。
    Settings { ack: bool },
    /// HEADERS 或 CONTINUATION 的 HeaderBlockFragment（padding/priority 已剥）。
    HeaderBlock { fragment: &'a [u8], end_headers: bool },
    /// header 块之外被跳过的其它帧。
    Skipped,
}

#[derive(Debug)]
pub(crate) enum FrameOutcome<'a> {
    /// 字节不足一个完整帧。
    NeedMore,
    /// 解析出一帧，`consumed` 为该帧总字节数（含 9 字节头）。
    Frame { event: FrameEvent<'a>, consumed: usize },
    /// 帧非法/帧序非法 → 匹配器应判 Unmatched。
    Invalid,
}

/// 跨帧状态：是否处于未闭合的 header 块中（期待哪个 stream 的 CONTINUATION）。
#[derive(Debug, Clone, Default)]
pub(crate) struct FrameReader {
    expect_continuation: Option<u32>,
}

impl FrameReader {
    pub(crate) fn next_frame<'a>(&mut self, data: &'a [u8]) -> FrameOutcome<'a> {
        if data.len() < FRAME_HEADER_LEN {
            return FrameOutcome::NeedMore;
        }
        let len = ((data[0] as usize) << 16) | ((data[1] as usize) << 8) | data[2] as usize;
        if len > MAX_FRAME_SIZE {
            return FrameOutcome::Invalid;
        }
        let typ = data[3];
        let flags = data[4];
        let stream_id = u32::from_be_bytes([data[5] & 0x7f, data[6], data[7], data[8]]);
        if data.len() < FRAME_HEADER_LEN + len {
            return FrameOutcome::NeedMore;
        }
        let payload = &data[FRAME_HEADER_LEN..FRAME_HEADER_LEN + len];
        let consumed = FRAME_HEADER_LEN + len;

        // 帧序校验（Go checkFrameOrder）。
        if let Some(expected) = self.expect_continuation {
            if typ != TYPE_CONTINUATION || stream_id != expected {
                return FrameOutcome::Invalid;
            }
        } else if typ == TYPE_CONTINUATION {
            return FrameOutcome::Invalid;
        }

        match typ {
            TYPE_SETTINGS => {
                let ack = flags & FLAG_SETTINGS_ACK != 0;
                // is_multiple_of 而非 `% 6 != 0`：clippy::manual_is_multiple_of。
                if stream_id != 0 || (ack && len != 0) || (!ack && !len.is_multiple_of(6)) {
                    return FrameOutcome::Invalid;
                }
                FrameOutcome::Frame { event: FrameEvent::Settings { ack }, consumed }
            }
            TYPE_HEADERS => {
                if stream_id == 0 {
                    return FrameOutcome::Invalid;
                }
                let mut frag = payload;
                let mut pad = 0usize;
                if flags & FLAG_PADDED != 0 {
                    let Some((&p, rest)) = frag.split_first() else {
                        return FrameOutcome::Invalid;
                    };
                    pad = p as usize;
                    frag = rest;
                }
                if flags & FLAG_PRIORITY != 0 {
                    if frag.len() < 5 {
                        return FrameOutcome::Invalid;
                    }
                    frag = &frag[5..];
                }
                if pad > frag.len() {
                    return FrameOutcome::Invalid;
                }
                frag = &frag[..frag.len() - pad];
                let end_headers = flags & FLAG_END_HEADERS != 0;
                self.expect_continuation = if end_headers { None } else { Some(stream_id) };
                FrameOutcome::Frame {
                    event: FrameEvent::HeaderBlock { fragment: frag, end_headers },
                    consumed,
                }
            }
            TYPE_CONTINUATION => {
                // 走到这里说明帧序校验已通过（正处于本 stream 的 header 块中）。
                let end_headers = flags & FLAG_END_HEADERS != 0;
                if end_headers {
                    self.expect_continuation = None;
                }
                FrameOutcome::Frame {
                    event: FrameEvent::HeaderBlock { fragment: payload, end_headers },
                    consumed,
                }
            }
            _ => FrameOutcome::Frame { event: FrameEvent::Skipped, consumed },
        }
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test http2::frame`
期望：PASS（9 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/http2 src/lib.rs
git commit -m "feat: internal HTTP/2 frame reader with frame-order validation"
```

### Task 10: 生成 HPACK 静态数据 — scripts/gen_hpack_tables.py → tables.rs

Huffman 码表 256 项×2 从本地 Go 源提取（手抄必错）；静态表 61 项直接内置在脚本里（RFC 7541 附录 A）。生成文件提交入库，脚本保留备查。

**Files:**
- Create: `scripts/gen_hpack_tables.py`
- Create: `src/http2/hpack/mod.rs`（暂时只声明 tables 子模块）
- Create: `src/http2/hpack/tables.rs`（生成）
- Modify: `src/http2/mod.rs`

- [ ] **Step 1: 写脚本**

```python
#!/usr/bin/env python3
"""Generate src/http2/hpack/tables.rs.

Huffman code tables are extracted from the local Go x/net copy
(~/go/pkg/mod/golang.org/x/net@v0.38.0/http2/hpack/tables.go) to avoid
transcription errors. The 61-entry static table is RFC 7541 Appendix A,
inlined here. Run once from the repo root:

    python3 scripts/gen_hpack_tables.py
"""
import pathlib
import re

GO_TABLES = pathlib.Path.home() / "go/pkg/mod/golang.org/x/net@v0.38.0/http2/hpack/tables.go"
OUT = pathlib.Path("src/http2/hpack/tables.rs")

STATIC_TABLE = [
    (":authority", ""), (":method", "GET"), (":method", "POST"), (":path", "/"),
    (":path", "/index.html"), (":scheme", "http"), (":scheme", "https"),
    (":status", "200"), (":status", "204"), (":status", "206"), (":status", "304"),
    (":status", "400"), (":status", "404"), (":status", "500"),
    ("accept-charset", ""), ("accept-encoding", "gzip, deflate"), ("accept-language", ""),
    ("accept-ranges", ""), ("accept", ""), ("access-control-allow-origin", ""),
    ("age", ""), ("allow", ""), ("authorization", ""), ("cache-control", ""),
    ("content-disposition", ""), ("content-encoding", ""), ("content-language", ""),
    ("content-length", ""), ("content-location", ""), ("content-range", ""),
    ("content-type", ""), ("cookie", ""), ("date", ""), ("etag", ""), ("expect", ""),
    ("expires", ""), ("from", ""), ("host", ""), ("if-match", ""),
    ("if-modified-since", ""), ("if-none-match", ""), ("if-range", ""),
    ("if-unmodified-since", ""), ("last-modified", ""), ("link", ""), ("location", ""),
    ("max-forwards", ""), ("proxy-authenticate", ""), ("proxy-authorization", ""),
    ("range", ""), ("referer", ""), ("refresh", ""), ("retry-after", ""),
    ("server", ""), ("set-cookie", ""), ("strict-transport-security", ""),
    ("transfer-encoding", ""), ("user-agent", ""), ("vary", ""), ("via", ""),
    ("www-authenticate", ""),
]


def extract_array(src: str, name: str) -> list[str]:
    m = re.search(rf"var {name} = \[256\](?:uint32|uint8)\{{(.*?)\}}", src, re.S)
    if not m:
        raise SystemExit(f"array {name} not found in {GO_TABLES}")
    vals = [v.strip() for v in m.group(1).split(",") if v.strip()]
    if len(vals) != 256:
        raise SystemExit(f"{name}: expected 256 entries, got {len(vals)}")
    return vals


def main() -> None:
    src = GO_TABLES.read_text()
    codes = extract_array(src, "huffmanCodes")
    lens = extract_array(src, "huffmanCodeLen")
    assert len(STATIC_TABLE) == 61

    lines = [
        "// @generated by scripts/gen_hpack_tables.py — do not edit by hand.",
        "// Huffman tables: RFC 7541 Appendix B (extracted from Go x/net hpack).",
        "// Static table: RFC 7541 Appendix A.",
        "",
        "pub(crate) static HUFFMAN_CODES: [u32; 256] = [",
    ]
    lines += [f"    {c}," for c in codes]
    lines += ["];", "", "pub(crate) static HUFFMAN_CODE_LENGTHS: [u8; 256] = ["]
    lines += [f"    {l}," for l in lens]
    lines += ["];", "", "/// 1-based indices 1..=61 map to STATIC_TABLE[index-1].",
              "pub(crate) static STATIC_TABLE: [(&str, &str); 61] = ["]
    # 注意用双引号：{n!r} 会输出 Python 单引号 repr，那不是合法 Rust。
    lines += [f'    ("{n}", "{v}"),' for n, v in STATIC_TABLE]
    lines += ["];", ""]
    OUT.write_text("\n".join(lines))
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: 运行脚本生成 tables.rs**

Run: `mkdir -p src/http2/hpack && python3 scripts/gen_hpack_tables.py`
期望：`wrote src/http2/hpack/tables.rs`；`grep -c ',' src/http2/hpack/tables.rs` 大于 570。

- [ ] **Step 3: 挂上模块并写抽检测试**

`src/http2/hpack/mod.rs`：

```rust
mod tables;

// Task 12 的解码器接入后 STATIC_TABLE 等全部被使用，届时删除该 allow。
#[allow(unused_imports)]
pub(crate) use tables::{HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS, STATIC_TABLE};

#[cfg(test)]
mod table_tests {
    use super::*;

    /// 抽检 RFC 7541 已知值，防提取错位。
    #[test]
    fn spot_check_tables() {
        assert_eq!(STATIC_TABLE[0], (":authority", ""));
        assert_eq!(STATIC_TABLE[1], (":method", "GET"));
        assert_eq!(STATIC_TABLE[30], ("content-type", ""));
        assert_eq!(STATIC_TABLE[60], ("www-authenticate", ""));
        // RFC 附录 B：'0'(0x30) 码 0x0 长 5；'a'(0x61) 码 0x3 长 5；
        // '!'(0x21) 码 0x3f8 长 10。
        assert_eq!((HUFFMAN_CODES[0x30], HUFFMAN_CODE_LENGTHS[0x30]), (0x0, 5));
        assert_eq!((HUFFMAN_CODES[0x61], HUFFMAN_CODE_LENGTHS[0x61]), (0x3, 5));
        assert_eq!((HUFFMAN_CODES[0x21], HUFFMAN_CODE_LENGTHS[0x21]), (0x3f8, 10));
    }
}
```

`src/http2/mod.rs` 追加（allow 理由同 frame，Task 13 删除）：

```rust
#[allow(dead_code)]
pub(crate) mod hpack;
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test spot_check_tables`
期望：PASS。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add scripts src/http2
git commit -m "feat: generated HPACK static and Huffman tables"
```

### Task 11: http2/hpack/huffman.rs — Huffman 解码

建树一次（`OnceLock`），逐位走树；结尾 padding 必须是 EOS 前缀（全 1）且长度 < 8 位，否则报错——对齐 Go 的 ExcessPadding / CorruptPadding / EOS 行为。

**Files:**
- Create: `src/http2/hpack/huffman.rs`
- Modify: `src/http2/hpack/mod.rs`

- [ ] **Step 1: 写失败测试**

对照 Go `hpack_test.go` 的 `TestHuffmanDecode*`（`~/go/pkg/mod/golang.org/x/net@v0.38.0/http2/hpack/hpack_test.go:391-432`）：

```rust
#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..clean.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&clean[i..i + 2], 16).unwrap())
            .collect()
    }

    /// RFC 7541 附录 C.4 的三条请求向量（Go TestHuffmanDecode 同源）。
    #[test]
    fn rfc_c4_vectors() {
        for (input, want) in [
            ("f1e3 c2e5 f23a 6ba0 ab90 f4ff", "www.example.com"),
            ("a8eb 1064 9cbf", "no-cache"),
            ("25a8 49e9 5ba9 7d7f", "custom-key"),
        ] {
            assert_eq!(decode(&hex(input)).unwrap(), want.as_bytes());
        }
    }

    /// RFC C.6 响应向量（动态表场景的字符串照样过 Huffman）。
    #[test]
    fn rfc_c6_strings() {
        assert_eq!(
            decode(&hex("6402")).unwrap(),
            b"302"
        );
        assert_eq!(
            decode(&hex("aec3 771a 4b")).unwrap(),
            b"private"
        );
        assert_eq!(
            decode(&hex("d07a be94 1054 d444 a820 0595 040b 8166 e082 a62d 1bff")).unwrap(),
            b"Mon, 21 Oct 2013 20:13:21 GMT"
        );
    }

    /// Go TestHuffmanDecodeExcessPadding：整字节的填充非法。
    #[test]
    fn excess_padding_rejected() {
        assert!(decode(&[0xff]).is_err()); // 8 位 padding ≥ 8 → 错
    }

    /// Go TestHuffmanDecodeEOS：出现完整 EOS 码非法。
    #[test]
    fn eos_rejected() {
        assert!(decode(&[0xff, 0xff, 0xff, 0xff]).is_err());
    }

    /// Go TestHuffmanDecodeCorruptPadding：padding 位不全为 1 非法。
    #[test]
    fn corrupt_padding_rejected() {
        assert!(decode(&[0x00]).is_err()); // '0' 的码是 00000，剩 3 个 0 padding
    }

    #[test]
    fn empty_input_ok() {
        assert_eq!(decode(&[]).unwrap(), Vec::<u8>::new());
    }
}
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test huffman`
期望：FAIL（`decode` 未定义）。

- [ ] **Step 3: 实现**

```rust
use std::sync::OnceLock;

use super::{HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HuffmanError;

#[derive(Default)]
struct Node {
    children: [Option<Box<Node>>; 2],
    sym: Option<u8>,
}

fn tree() -> &'static Node {
    static TREE: OnceLock<Node> = OnceLock::new();
    TREE.get_or_init(|| {
        let mut root = Node::default();
        for sym in 0..256usize {
            let code = HUFFMAN_CODES[sym];
            let len = HUFFMAN_CODE_LENGTHS[sym];
            let mut node = &mut root;
            for j in (0..len).rev() {
                let bit = ((code >> j) & 1) as usize;
                node = node.children[bit].get_or_insert_with(Default::default);
            }
            node.sym = Some(sym as u8);
        }
        root
    })
}

/// Huffman-decode an HPACK string literal. Errors on: a path leaving the
/// code tree (includes any complete EOS), padding of 8+ bits, or padding
/// bits that are not all ones (must be an EOS prefix, RFC 7541 §5.2).
pub(crate) fn decode(input: &[u8]) -> Result<Vec<u8>, HuffmanError> {
    let root = tree();
    let mut out = Vec::with_capacity(input.len() * 8 / 5);
    let mut node = root;
    let mut depth = 0u32; // 自上个符号起走过的位数
    let mut path_all_ones = true;

    for &byte in input {
        for i in (0..8).rev() {
            let bit = ((byte >> i) & 1) as usize;
            node = match &node.children[bit] {
                Some(n) => n,
                None => return Err(HuffmanError),
            };
            depth += 1;
            if bit == 0 {
                path_all_ones = false;
            }
            if let Some(sym) = node.sym {
                out.push(sym);
                node = root;
                depth = 0;
                path_all_ones = true;
            }
        }
    }

    // 结尾残余必须是 EOS 的前缀：< 8 位且全 1。
    if depth >= 8 || !path_all_ones {
        return Err(HuffmanError);
    }
    Ok(out)
}
```

`mod.rs` 追加 `mod huffman;`（Task 12 的解码器直接用 `huffman::decode`；
在那之前 dead_code 由 `src/http2/mod.rs` 上的 `#[allow(dead_code)]` 放行，
无需任何 re-export）。

- [ ] **Step 4: 运行确认通过**

Run: `cargo test huffman`
期望：PASS（6 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/http2/hpack
git commit -m "feat: HPACK Huffman decoding with strict padding validation"
```

---

## Chunk 4: HTTP/2 内部模块（下）— HPACK 解码器与 HTTP/2 匹配器

### Task 12: http2/hpack/mod.rs — HPACK 解码器（只解码）

覆盖 RFC 7541 §5/§6 全部表示形式：变长整数、字符串字面量（含 Huffman 位）、索引字段、增量索引字面量、不索引/永不索引字面量、动态表大小更新（上限 4096，超出即错）。动态表初始 4 KiB 对齐 Go `hpack.NewDecoder(4<<10, ...)`。**跨片段状态**：一个字段表示可以横跨 CONTINUATION 片段边界，解码器用 `save_buf` 暂存不完整的尾部（对齐 Go `Decoder.Write` 的 saveBuf）；`finish()` 在 END_HEADERS 时校验无残留。

**Files:**
- Modify: `src/http2/hpack/mod.rs`

- [ ] **Step 1: 写失败测试（mod.rs 底部）**

向量与 Go `hpack_test.go` 同源（RFC 7541 附录 C），完整移植 C.3/C.4/C.5/C.6 四个系列（每个系列 2-3 块、跨块共享动态表，C.5/C.6 覆盖驱逐）。**先移植下面代码，再对照 Go 测试文件核对每个期望值**（`~/go/pkg/mod/golang.org/x/net@v0.38.0/http2/hpack/hpack_test.go:138-390`）：

```rust
#[cfg(test)]
mod decoder_tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..clean.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&clean[i..i + 2], 16).unwrap())
            .collect()
    }

    fn decode_block(d: &mut HpackDecoder, block: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        d.decode_fragment(block, &mut |n, v| out.push((n.to_vec(), v.to_vec())))
            .expect("decode");
        d.finish().expect("complete block");
        out
    }

    fn pairs(fields: &[(&str, &str)]) -> Vec<(Vec<u8>, Vec<u8>)> {
        fields
            .iter()
            .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect()
    }

    /// RFC C.3：三个请求块，无 Huffman，动态表逐块增长。
    #[test]
    fn rfc_c3_requests_no_huffman() {
        let mut d = HpackDecoder::new(4096);
        let got = decode_block(&mut d, &hex("8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d"));
        assert_eq!(got, pairs(&[
            (":method", "GET"), (":scheme", "http"), (":path", "/"),
            (":authority", "www.example.com"),
        ]));

        let got = decode_block(&mut d, &hex("8286 84be 5808 6e6f 2d63 6163 6865"));
        assert_eq!(got, pairs(&[
            (":method", "GET"), (":scheme", "http"), (":path", "/"),
            (":authority", "www.example.com"), ("cache-control", "no-cache"),
        ]));

        let got = decode_block(
            &mut d,
            &hex("8287 85bf 400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65"),
        );
        assert_eq!(got, pairs(&[
            (":method", "GET"), (":scheme", "https"), (":path", "/index.html"),
            (":authority", "www.example.com"), ("custom-key", "custom-value"),
        ]));
    }

    /// RFC C.4：同 C.3 但字符串走 Huffman。
    #[test]
    fn rfc_c4_requests_huffman() {
        let mut d = HpackDecoder::new(4096);
        let got = decode_block(&mut d, &hex("8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff"));
        assert_eq!(got, pairs(&[
            (":method", "GET"), (":scheme", "http"), (":path", "/"),
            (":authority", "www.example.com"),
        ]));

        let got = decode_block(&mut d, &hex("8286 84be 5886 a8eb 1064 9cbf"));
        assert_eq!(got, pairs(&[
            (":method", "GET"), (":scheme", "http"), (":path", "/"),
            (":authority", "www.example.com"), ("cache-control", "no-cache"),
        ]));

        let got = decode_block(
            &mut d,
            &hex("8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf"),
        );
        assert_eq!(got, pairs(&[
            (":method", "GET"), (":scheme", "https"), (":path", "/index.html"),
            (":authority", "www.example.com"), ("custom-key", "custom-value"),
        ]));
    }

    /// RFC C.5：响应系列，动态表上限 256，第三块触发驱逐。
    #[test]
    fn rfc_c5_responses_no_huffman() {
        let mut d = HpackDecoder::new(256);
        let got = decode_block(
            &mut d,
            &hex(
                "4803 3330 3258 0770 7269 7661 7465 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 \
                 2032 303a 3133 3a32 3120 474d 546e 1768 7474 7073 3a2f 2f77 7777 2e65 7861 6d70 \
                 6c65 2e63 6f6d",
            ),
        );
        assert_eq!(got, pairs(&[
            (":status", "302"), ("cache-control", "private"),
            ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
            ("location", "https://www.example.com"),
        ]));

        let got = decode_block(&mut d, &hex("4803 3330 37c1 c0bf"));
        assert_eq!(got, pairs(&[
            (":status", "307"), ("cache-control", "private"),
            ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
            ("location", "https://www.example.com"),
        ]));

        let got = decode_block(
            &mut d,
            &hex(
                "88c1 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 2032 303a 3133 3a32 3220 474d \
                 54c0 5a04 677a 6970 7738 666f 6f3d 4153 444a 4b48 514b 425a 584f 5157 454f 5049 \
                 5541 5851 5745 4f49 553b 206d 6178 2d61 6765 3d33 3630 303b 2076 6572 7369 6f6e \
                 3d31",
            ),
        );
        assert_eq!(got, pairs(&[
            (":status", "200"), ("cache-control", "private"),
            ("date", "Mon, 21 Oct 2013 20:13:22 GMT"),
            ("location", "https://www.example.com"), ("content-encoding", "gzip"),
            ("set-cookie", "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"),
        ]));
    }

    /// RFC C.6：同 C.5 但 Huffman 编码。
    #[test]
    fn rfc_c6_responses_huffman() {
        let mut d = HpackDecoder::new(256);
        let got = decode_block(
            &mut d,
            &hex(
                "4882 6402 5885 aec3 771a 4b61 96d0 7abe 9410 54d4 44a8 2005 9504 0b81 66e0 82a6 \
                 2d1b ff6e 919d 29ad 1718 63c7 8f0b 97c8 e9ae 82ae 43d3",
            ),
        );
        assert_eq!(got, pairs(&[
            (":status", "302"), ("cache-control", "private"),
            ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
            ("location", "https://www.example.com"),
        ]));

        let got = decode_block(&mut d, &hex("4883 640e ffc1 c0bf"));
        assert_eq!(got, pairs(&[
            (":status", "307"), ("cache-control", "private"),
            ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
            ("location", "https://www.example.com"),
        ]));

        let got = decode_block(
            &mut d,
            &hex(
                "88c1 6196 d07a be94 1054 d444 a820 0595 040b 8166 e084 a62d 1bff c05a 839b d9ab \
                 77ad 94e7 821d d7f2 e6c7 b335 dfdf cd5b 3960 d5af 2708 7f36 72c1 ab27 0fb5 291f \
                 9587 3160 65c0 03ed 4ee5 b106 3d50 07",
            ),
        );
        assert_eq!(got, pairs(&[
            (":status", "200"), ("cache-control", "private"),
            ("date", "Mon, 21 Oct 2013 20:13:22 GMT"),
            ("location", "https://www.example.com"), ("content-encoding", "gzip"),
            ("set-cookie", "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"),
        ]));
    }

    /// 变长整数边界（Go TestReadVarInt 精选）。
    #[test]
    fn varint_decoding() {
        // 7 位前缀：0x7f + 后续字节。
        assert_eq!(read_int(&[0x0a], 5).unwrap(), Some((10, 1)));
        assert_eq!(read_int(&[0x1f, 0x9a, 0x0a], 5).unwrap(), Some((1337, 3)));
        assert_eq!(read_int(&[0x2a], 8).unwrap(), Some((42, 1)));
        // 不完整 → 要更多字节。
        assert_eq!(read_int(&[0x1f], 5).unwrap(), None);
        assert_eq!(read_int(&[0x1f, 0x80], 5).unwrap(), None);
        // 溢出保护。
        assert!(read_int(&[0x1f, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f], 5).is_err());
    }

    /// 跨片段：一个字段表示劈成两半喂（对齐 Go TestSlowIncrementalDecode 思路）。
    #[test]
    fn cross_fragment_save_buf() {
        let block = hex("400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65");
        for split in 1..block.len() - 1 {
            let mut d = HpackDecoder::new(4096);
            let mut out = Vec::new();
            d.decode_fragment(&block[..split], &mut |n, v| out.push((n.to_vec(), v.to_vec())))
                .unwrap();
            d.decode_fragment(&block[split..], &mut |n, v| out.push((n.to_vec(), v.to_vec())))
                .unwrap();
            d.finish().unwrap();
            assert_eq!(out, pairs(&[("custom-key", "custom-value")]), "split={split}");
        }
    }

    /// END_HEADERS 时有残留 → finish 报错。
    #[test]
    fn truncated_block_fails_finish() {
        let mut d = HpackDecoder::new(4096);
        d.decode_fragment(&hex("40"), &mut |_, _| {}).unwrap();
        assert!(d.finish().is_err());
    }

    /// 动态表大小更新不得超过解码器上限（Go：DecodingError）。
    #[test]
    fn dyn_size_update_over_limit_fails() {
        let mut d = HpackDecoder::new(4096);
        // 001xxxxx，5 位前缀整数：0x3f 0xe2 0x1f = 4096+... > 4096
        let res = d.decode_fragment(&hex("3fe2 1f"), &mut |_, _| {});
        assert!(res.is_err());
    }

    /// 索引 0 或越界索引非法。
    #[test]
    fn bad_index_fails() {
        let mut d = HpackDecoder::new(4096);
        assert!(d.decode_fragment(&[0x80], &mut |_, _| {}).is_err()); // index 0
        let mut d = HpackDecoder::new(4096);
        // 0xbf = 索引 63（动态表区），动态表为空 → 越界错误。
        assert!(d.decode_fragment(&[0xbf], &mut |_, _| {}).is_err());
    }
}
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test hpack`
期望：FAIL（`HpackDecoder` 未定义）。

- [ ] **Step 3: 实现（mod.rs，替换 Task 11 的临时 allow）**

```rust
mod huffman;
mod tables;

use std::collections::VecDeque;

pub(crate) use tables::{HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS, STATIC_TABLE};

/// HPACK 解码错误（对匹配器而言一律意味着 Unmatched）。
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HpackError;

impl From<huffman::HuffmanError> for HpackError {
    fn from(_: huffman::HuffmanError) -> Self {
        HpackError
    }
}

/// RFC 7541 §5.1 变长整数。返回 Ok(None) = 字节不足。
/// 返回 Ok(Some((value, consumed)))。
pub(crate) fn read_int(buf: &[u8], prefix_bits: u8) -> Result<Option<(u64, usize)>, HpackError> {
    debug_assert!((1..=8).contains(&prefix_bits));
    let Some(&first) = buf.first() else { return Ok(None) };
    let mask = (1u64 << prefix_bits) - 1;
    let mut v = first as u64 & mask;
    if v < mask {
        return Ok(Some((v, 1)));
    }
    let mut shift = 0u32;
    for (i, &b) in buf[1..].iter().enumerate() {
        v = v
            .checked_add(((b & 0x7f) as u64) << shift)
            .ok_or(HpackError)?;
        if b & 0x80 == 0 {
            return Ok(Some((v, i + 2)));
        }
        shift += 7;
        if shift > 28 {
            // 溢出保护（比 Go readVarInt 更严：只拒绝 ≥2^33 量级的荒谬
            // 长度，且方向朝 Unmatched 安全侧）。
            return Err(HpackError);
        }
    }
    Ok(None)
}

/// §5.2 字符串字面量。返回 Ok(None) = 字节不足。
fn read_string(buf: &[u8]) -> Result<Option<(Vec<u8>, usize)>, HpackError> {
    let Some((len, consumed)) = read_int(buf, 7)? else { return Ok(None) };
    let len = usize::try_from(len).map_err(|_| HpackError)?;
    let huff = buf[0] & 0x80 != 0;
    let Some(raw) = buf.get(consumed..consumed + len) else { return Ok(None) };
    let s = if huff { huffman::decode(raw)? } else { raw.to_vec() };
    Ok(Some((s, consumed + len)))
}

#[derive(Debug, Clone, Default)]
struct DynTable {
    entries: VecDeque<(Vec<u8>, Vec<u8>)>, // 头部 = 最新
    size: usize,
    max_size: usize,
}

impl DynTable {
    fn insert(&mut self, name: Vec<u8>, value: Vec<u8>) {
        let entry_size = 32 + name.len() + value.len();
        self.size += entry_size;
        self.entries.push_front((name, value));
        self.evict();
    }

    fn set_max_size(&mut self, max: usize) {
        self.max_size = max;
        self.evict();
    }

    fn evict(&mut self) {
        while self.size > self.max_size {
            let Some((n, v)) = self.entries.pop_back() else { break };
            self.size -= 32 + n.len() + v.len();
        }
    }

    fn get(&self, i: usize) -> Option<&(Vec<u8>, Vec<u8>)> {
        self.entries.get(i)
    }
}

/// 只解码的 HPACK 解码器。`allowed_max` 固定为构造值（对齐 Go
/// NewDecoder 的初始 maxDynamicTableSize 即 allowedMaxSize）。
#[derive(Debug, Clone)]
pub(crate) struct HpackDecoder {
    table: DynTable,
    allowed_max: usize,
    save_buf: Vec<u8>, // 跨片段的不完整字段表示
}

impl HpackDecoder {
    pub(crate) fn new(max_dynamic_table_size: usize) -> Self {
        let mut table = DynTable::default();
        table.set_max_size(max_dynamic_table_size);
        HpackDecoder {
            table,
            allowed_max: max_dynamic_table_size,
            save_buf: Vec::new(),
        }
    }

    /// 解码一个 HeaderBlockFragment；完整解出的字段经 emit 逐个回调，
    /// 不完整的尾部字节暂存到 save_buf 留给下个片段。
    pub(crate) fn decode_fragment(
        &mut self,
        frag: &[u8],
        emit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Result<(), HpackError> {
        if self.save_buf.is_empty() {
            let consumed = self.run(frag, emit)?;
            self.save_buf.extend_from_slice(&frag[consumed..]);
        } else {
            let mut work = std::mem::take(&mut self.save_buf);
            work.extend_from_slice(frag);
            let consumed = self.run(&work, emit)?;
            work.drain(..consumed);
            self.save_buf = work;
        }
        Ok(())
    }

    /// END_HEADERS 到达时调用：残留未完成的字段表示 = 非法块。
    pub(crate) fn finish(&mut self) -> Result<(), HpackError> {
        if self.save_buf.is_empty() {
            Ok(())
        } else {
            self.save_buf.clear();
            Err(HpackError)
        }
    }

    /// 从 buf 开头连续解码完整表示，返回总消费字节数。
    fn run(
        &mut self,
        buf: &[u8],
        emit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Result<usize, HpackError> {
        let mut pos = 0usize;
        while pos < buf.len() {
            match self.parse_one(&buf[pos..], emit)? {
                Some(consumed) => pos += consumed,
                None => break, // 剩余是不完整表示
            }
        }
        Ok(pos)
    }

    /// 解析单个字段表示。Ok(None) = 字节不足。
    fn parse_one(
        &mut self,
        buf: &[u8],
        emit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Result<Option<usize>, HpackError> {
        let b0 = buf[0];
        if b0 & 0x80 != 0 {
            // §6.1 索引字段。
            let Some((index, consumed)) = read_int(buf, 7)? else { return Ok(None) };
            let (name, value) = self.lookup(index)?;
            emit(&name, &value);
            return Ok(Some(consumed));
        }
        if b0 & 0xc0 == 0x40 {
            // §6.2.1 增量索引字面量。
            return self.parse_literal(buf, 6, true, emit);
        }
        if b0 & 0xe0 == 0x20 {
            // §6.3 动态表大小更新。
            let Some((size, consumed)) = read_int(buf, 5)? else { return Ok(None) };
            let size = usize::try_from(size).map_err(|_| HpackError)?;
            if size > self.allowed_max {
                return Err(HpackError);
            }
            self.table.set_max_size(size);
            return Ok(Some(consumed));
        }
        // §6.2.2 (0000xxxx) 不索引 / §6.2.3 (0001xxxx) 永不索引：解码行为相同。
        self.parse_literal(buf, 4, false, emit)
    }

    fn parse_literal(
        &mut self,
        buf: &[u8],
        prefix_bits: u8,
        add_to_table: bool,
        emit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Result<Option<usize>, HpackError> {
        let Some((name_index, mut pos)) = read_int(buf, prefix_bits)? else { return Ok(None) };
        let name: Vec<u8>;
        if name_index == 0 {
            let Some((n, used)) = read_string(&buf[pos..])? else { return Ok(None) };
            name = n;
            pos += used;
        } else {
            name = self.lookup(name_index)?.0;
        }
        let Some((value, used)) = read_string(&buf[pos..])? else { return Ok(None) };
        pos += used;
        emit(&name, &value);
        if add_to_table {
            self.table.insert(name, value);
        }
        Ok(Some(pos))
    }

    /// 1..=61 静态表；62.. 动态表（62 = 最新插入）。
    fn lookup(&self, index: u64) -> Result<(Vec<u8>, Vec<u8>), HpackError> {
        if index == 0 {
            return Err(HpackError);
        }
        let index = usize::try_from(index).map_err(|_| HpackError)?;
        if index <= STATIC_TABLE.len() {
            let (n, v) = STATIC_TABLE[index - 1];
            return Ok((n.as_bytes().to_vec(), v.as_bytes().to_vec()));
        }
        self.table
            .get(index - STATIC_TABLE.len() - 1)
            .cloned()
            .ok_or(HpackError)
    }
}
```

（清理：删除 Task 10 加在 tables re-export 上的 `#[allow(unused_imports)]`——解码器接入后全部被使用。`src/http2/mod.rs` 上的 `#[allow(dead_code)]` 保留到 Task 13。）

- [ ] **Step 4: 运行确认通过**

Run: `cargo test hpack`
期望：PASS（本任务 9 个 + Huffman 6 个 + 抽检 1 个）。

- [ ] **Step 5: 对照 Go 测试补漏**

打开 `~/go/pkg/mod/golang.org/x/net@v0.38.0/http2/hpack/hpack_test.go`，核对 `TestDecodeC3/C4/C5/C6` 的每个期望字段与本文件测试一致（特别是 C.5/C.6 第三块的驱逐后动态表内容）。发现不一致以 Go 为准修正测试或实现。

- [ ] **Step 6: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/http2/hpack
git commit -m "feat: decode-only HPACK decoder validated against RFC 7541 vectors"
```

### Task 13: matchers/http2.rs — Http2 与 Http2HeaderField 家族

判定逻辑对齐设计文档 §5（Go `matchHTTP2Field`）：

- 判定粒度是**帧片段**：每处理完一个 HeaderBlock 帧后检查（不在 HPACK 回调里提前终止）；同片段内目标 header 重复出现取 sticky-OR。
- Unmatched 终止条件：首个 header 块 `END_HEADERS` 仍未出现目标名；preface 不符；帧序/帧解析/HPACK 错误。
- SendSettings：见到客户端非 ACK SETTINGS 帧且**本次 advance 返回 NeedMore 时**才经 emit 回写（有意的良性差异：同次调用内已能判定则跳过回写）；"已发送"标记在实例中；ACK 不触发回写。

**Files:**
- Create: `src/matchers/http2.rs`
- Modify: `src/matchers/mod.rs`、`src/lib.rs`

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    fn frame(typ: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len();
        let mut f = vec![
            (len >> 16) as u8, (len >> 8) as u8, len as u8,
            typ, flags,
            (stream_id >> 24) as u8 & 0x7f, (stream_id >> 16) as u8,
            (stream_id >> 8) as u8, stream_id as u8,
        ];
        f.extend_from_slice(payload);
        f
    }

    /// 字面量（不索引、新名字）HPACK 编码：足够测试用。
    fn hpack_literal(name: &str, value: &str) -> Vec<u8> {
        let mut b = vec![0x00, name.len() as u8];
        b.extend_from_slice(name.as_bytes());
        b.push(value.len() as u8);
        b.extend_from_slice(value.as_bytes());
        b
    }

    fn headers_frame(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
        let frag: Vec<u8> = fields.iter().flat_map(|(n, v)| hpack_literal(n, v)).collect();
        frame(0x1, flags, 1, &frag)
    }

    const END_HEADERS: u8 = 0x4;
    const END_STREAM: u8 = 0x1;

    // ---- Http2（preface 前缀）----

    #[test]
    fn http2_preface() {
        let mut m = Http2::new();
        assert_eq!(m.advance(&PREFACE[..5], false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(PREFACE, false), MatchResult::Matched);
        let mut m = Http2::new();
        assert_eq!(m.advance(b"GET / HTTP/1.1", false), MatchResult::Unmatched);
    }

    // ---- Http2HeaderField ----

    fn wire(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&headers_frame(fields, flags));
        w
    }

    #[test]
    fn header_field_match() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/grpc")], END_HEADERS | END_STREAM);
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    #[test]
    fn header_field_value_mismatch() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "text/html")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    /// 设计文档 §5 判定条件 1：END_HEADERS 仍未出现目标名 → Unmatched。
    /// （Go 测试套件没有覆盖，这里必须有。）
    #[test]
    fn header_field_absent_at_end_headers_unmatches() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(&[("x-other", "1")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    /// sticky-OR：同一片段内目标名重复，任一值命中即 Matched——
    /// "第一个不匹配值立即 Unmatched"的实现与 Go 路由结果相反，禁止。
    #[test]
    fn header_field_repeated_name_sticky_or() {
        let mut m = Http2HeaderField::new("x-tenant", "prod");
        let w = wire(&[("x-tenant", "staging"), ("x-tenant", "prod")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// 判定粒度是帧片段：目标名出现在无 END_HEADERS 的 HEADERS 帧里，
    /// 该帧处理完即判定（不等 CONTINUATION）。
    #[test]
    fn decision_at_fragment_containing_name() {
        let mut m = Http2HeaderField::new("x-t", "1");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&headers_frame(&[("x-t", "1")], 0)); // 无 END_HEADERS
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// 字节逐段到达走 NeedMore。
    #[test]
    fn incremental_needmore_then_match() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/grpc")], END_HEADERS);
        for cut in [3usize, 24, 30] {
            assert_eq!(
                m.advance(&w[..cut], false),
                MatchResult::NeedMore { emit: None },
                "cut={cut}"
            );
        }
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// preface 不符立即 Unmatched。
    #[test]
    fn wrong_preface_unmatches() {
        let mut m = Http2HeaderField::new("a", "b");
        assert_eq!(m.advance(b"GET / HTTP/1.1\r\n", false), MatchResult::Unmatched);
    }

    /// 帧序非法（无前导 HEADERS 的 CONTINUATION）→ Unmatched。
    #[test]
    fn bad_frame_order_unmatches() {
        let mut m = Http2HeaderField::new("a", "b");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x9, END_HEADERS, 1, &hpack_literal("a", "b")));
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    /// HEADERS + CONTINUATION 分块传输的 header 块正确拼接判定。
    #[test]
    fn continuation_completes_block() {
        let mut m = Http2HeaderField::new("x-late", "yes");
        let frag = hpack_literal("x-late", "yes");
        let (a, b) = frag.split_at(3); // 表示劈到两个帧里（考验 save_buf）
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x1, 0, 1, a));
        w.extend_from_slice(&frame(0x9, END_HEADERS, 1, b));
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// eof 且未判定 → Unmatched。
    #[test]
    fn eof_unmatches() {
        let mut m = Http2HeaderField::new("a", "b");
        assert_eq!(m.advance(PREFACE, true), MatchResult::Unmatched);
    }

    // ---- Prefix 变体 ----

    #[test]
    fn header_field_prefix() {
        let mut m = Http2HeaderFieldPrefix::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/grpc+proto")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
        let mut m = Http2HeaderFieldPrefix::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/json")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    // ---- SendSettings 变体 ----

    const SERVER_SETTINGS_WIRE: [u8; 9] = [0, 0, 0, 0x04, 0, 0, 0, 0, 0];

    /// 收到客户端非 ACK SETTINGS 且尚不能判定 → NeedMore 携带服务端 SETTINGS。
    #[test]
    fn send_settings_emits_once_on_needmore() {
        let mut m = Http2HeaderFieldSendSettings::new("content-type", "application/grpc");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0, 0, &[])); // 客户端空 SETTINGS
        assert_eq!(
            m.advance(&w, false),
            MatchResult::NeedMore { emit: Some(bytes::Bytes::from_static(&SERVER_SETTINGS_WIRE)) }
        );
        // 再次 NeedMore 不重复回写。
        assert_eq!(m.advance(&w, false), MatchResult::NeedMore { emit: None });
    }

    /// 有意的良性差异：同次 advance 已能判定 → 跳过回写。
    #[test]
    fn send_settings_skipped_when_decidable_in_same_call() {
        let mut m = Http2HeaderFieldSendSettings::new("content-type", "application/grpc");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0, 0, &[]));
        w.extend_from_slice(&headers_frame(
            &[("content-type", "application/grpc")],
            END_HEADERS,
        ));
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// 对 ACK 不回写（对齐 Go）。
    #[test]
    fn send_settings_ignores_ack() {
        let mut m = Http2HeaderFieldSendSettings::new("a", "b");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0x1, 0, &[])); // ACK
        assert_eq!(m.advance(&w, false), MatchResult::NeedMore { emit: None });
    }

    #[test]
    fn send_settings_prefix_variant() {
        let mut m = Http2HeaderFieldPrefixSendSettings::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/grpc+proto")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }
}
```

`mod.rs` 追加 `mod http2;` 与导出；`lib.rs` 导出最终为：

```rust
pub use matchers::{
    Any, Http1, Http1Fast, Http1HeaderField, Http1HeaderFieldPrefix, Http2, Http2HeaderField,
    Http2HeaderFieldPrefix, Http2HeaderFieldPrefixSendSettings, Http2HeaderFieldSendSettings,
    Prefix, Tls, TlsVersion,
};
```

- [ ] **Step 2: 运行确认失败**

Run: `cargo test matchers::http2`
期望：FAIL。

- [ ] **Step 3: 实现**

```rust
use bytes::Bytes;

use crate::http2::frame::{FrameEvent, FrameOutcome, FrameReader};
use crate::http2::hpack::HpackDecoder;
use crate::matcher::{MatchResult, Matcher};
use crate::matchers::Prefix;

/// 24 字节 HTTP/2 client preface。
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// 空的服务端 SETTINGS 帧（Go framer.WriteSettings() 的线上字节）。
const SERVER_SETTINGS: [u8; 9] = [0, 0, 0, 0x04, 0, 0, 0, 0, 0];
/// 对齐 Go hpack.NewDecoder(4<<10, ...)。
const HPACK_TABLE_SIZE: usize = 4 << 10;

/// Matches HTTP/2 connections by the 24-byte client preface.
#[derive(Debug, Clone)]
pub struct Http2 {
    inner: Prefix,
}

impl Http2 {
    /// New preface matcher.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Http2 { inner: Prefix::new([H2_PREFACE]) }
    }
}

impl Matcher for Http2 {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.inner.advance(data, eof)
    }
}

/// 四个公开变体共享的状态机。
#[derive(Debug, Clone)]
struct H2Field {
    name: Vec<u8>,
    value: Vec<u8>,
    prefix_cmp: bool,
    send_settings: bool,
    // ---- 跨 advance 的解析进度 ----
    consumed: usize,
    preface_done: bool,
    reader: FrameReader,
    hpack: HpackDecoder,
    name_seen: bool,
    value_matched: bool,
    settings_sent: bool,
    pending_settings: bool,
}

impl H2Field {
    fn new(name: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>, prefix_cmp: bool, send_settings: bool) -> Self {
        H2Field {
            name: name.into(),
            value: value.into(),
            prefix_cmp,
            send_settings,
            consumed: 0,
            preface_done: false,
            reader: FrameReader::default(),
            hpack: HpackDecoder::new(HPACK_TABLE_SIZE),
            name_seen: false,
            value_matched: false,
            settings_sent: false,
            pending_settings: false,
        }
    }

    fn need_more(&mut self, eof: bool) -> MatchResult {
        if eof {
            // eof 后回写既无意义又污染连接（设计文档 §4）。
            return MatchResult::Unmatched;
        }
        let emit = if self.send_settings && self.pending_settings && !self.settings_sent {
            self.settings_sent = true;
            self.pending_settings = false;
            Some(Bytes::from_static(&SERVER_SETTINGS))
        } else {
            None
        };
        MatchResult::NeedMore { emit }
    }

    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        if !self.preface_done {
            if data.len() < H2_PREFACE.len() {
                return if H2_PREFACE[..data.len()] == *data {
                    self.need_more(eof)
                } else {
                    MatchResult::Unmatched
                };
            }
            if &data[..H2_PREFACE.len()] != H2_PREFACE {
                return MatchResult::Unmatched;
            }
            self.preface_done = true;
            self.consumed = H2_PREFACE.len();
        }

        loop {
            match self.reader.next_frame(&data[self.consumed..]) {
                FrameOutcome::NeedMore => return self.need_more(eof),
                FrameOutcome::Invalid => return MatchResult::Unmatched,
                FrameOutcome::Frame { event, consumed } => {
                    self.consumed += consumed;
                    match event {
                        FrameEvent::Skipped => {}
                        FrameEvent::Settings { ack } => {
                            if !ack && !self.settings_sent {
                                self.pending_settings = true;
                            }
                        }
                        FrameEvent::HeaderBlock { fragment, end_headers } => {
                            // 拆借用：回调里只动判定标记，不碰解析状态。
                            let (name, value, prefix_cmp) =
                                (&self.name, &self.value, self.prefix_cmp);
                            let (name_seen, value_matched) =
                                (&mut self.name_seen, &mut self.value_matched);
                            let ok = self.hpack.decode_fragment(fragment, &mut |n, v| {
                                if n == &name[..] {
                                    *name_seen = true;
                                    let hit = if prefix_cmp {
                                        v.starts_with(&value[..])
                                    } else {
                                        v == &value[..]
                                    };
                                    if hit {
                                        *value_matched = true;
                                    }
                                }
                            });
                            if ok.is_err() {
                                return MatchResult::Unmatched;
                            }
                            if end_headers && self.hpack.finish().is_err() {
                                return MatchResult::Unmatched;
                            }
                            // 判定粒度 = 帧片段：处理完本帧再看结果。
                            // 目标名已出现，或首个 header 块结束 → 终态。
                            if self.name_seen || end_headers {
                                return if self.name_seen && self.value_matched {
                                    MatchResult::Matched
                                } else {
                                    MatchResult::Unmatched
                                };
                            }
                        }
                    }
                }
            }
        }
    }
}

macro_rules! h2_field_matcher {
    ($(#[$doc:meta])* $name:ident, prefix_cmp: $p:expr, send_settings: $s:expr) => {
        $(#[$doc])*
        #[derive(Debug, Clone)]
        pub struct $name(H2Field);

        impl $name {
            /// 构造匹配器。`name` 须为线上格式（HTTP/2 header 名一律小写），
            /// 比较为字节精确比较，不做大小写折叠（对齐 Go）。
            pub fn new(name: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Self {
                $name(H2Field::new(name.as_ref().to_vec(), value.as_ref().to_vec(), $p, $s))
            }
        }

        impl Matcher for $name {
            fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
                self.0.advance(data, eof)
            }
        }
    };
}

h2_field_matcher!(
    /// Matches the first HTTP/2 header block whose header `name` equals
    /// `value` (any occurrence — sticky OR across repeats). Unmatches at
    /// `END_HEADERS` if the name never appeared.
    Http2HeaderField, prefix_cmp: false, send_settings: false
);
h2_field_matcher!(
    /// Like [`Http2HeaderField`] but matches when the value *starts with*
    /// the given prefix.
    Http2HeaderFieldPrefix, prefix_cmp: true, send_settings: false
);
h2_field_matcher!(
    /// [`Http2HeaderField`] variant that writes the server SETTINGS frame
    /// back while still waiting for data — required by clients (Java gRPC)
    /// that won't send HEADERS before seeing server SETTINGS.
    ///
    /// # Connection-pollution warning
    ///
    /// This matcher may write the server SETTINGS and *then* return
    /// `Unmatched` (value mismatch). The connection falls through to the
    /// next route with bytes on the wire its handler never sent — and the
    /// client will ACK them, which h2-based servers (tonic/hyper) treat as
    /// a protocol error. Prefer [`Http2HeaderField`]; if you need this
    /// variant, make it your only (or last) HTTP/2-class route.
    Http2HeaderFieldSendSettings, prefix_cmp: false, send_settings: true
);
h2_field_matcher!(
    /// Prefix-compare variant of [`Http2HeaderFieldSendSettings`]. Same
    /// connection-pollution warning applies.
    Http2HeaderFieldPrefixSendSettings, prefix_cmp: true, send_settings: true
);
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test matchers::http2`
期望：PASS（16 个测试）。

- [ ] **Step 5: 移除临时 allow**

匹配器已接入，`src/http2/mod.rs` 里 Task 9/10 加的两个
`#[allow(dead_code)]` 删除，确认 clippy 仍干净：

Run: `cargo clippy --all-targets -- -D warnings`
期望：无警告。

- [ ] **Step 6: 提交**

```bash
cargo fmt
git add src/matchers src/http2 src/lib.rs
git commit -m "feat: Http2 and Http2HeaderField matcher family with SendSettings variants"
```

---

## Chunk 5: 运行时（上）— MuxConn 与 MuxListener

### Task 14: conn.rs — MuxConn

**Files:**
- Create: `src/conn.rs`
- Modify: `src/lib.rs`

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// 先吐尽 replay，再透传底层；replay 边界不产生假 EOF
    /// （Go TestRead 修的那个 bug 的单测版）。
    #[tokio::test]
    async fn read_replay_then_io_no_false_eof() {
        let (mut far, near) = tokio::io::duplex(64);
        far.write_all(b" world").await.unwrap();
        drop(far); // 底层随后 EOF

        let mut conn = MuxConn::new(Bytes::from_static(b"hello"), near);
        // 小目标缓冲：replay 分两次吐。
        let mut buf = [0u8; 3];
        assert_eq!(conn.read(&mut buf).await.unwrap(), 3);
        assert_eq!(&buf, b"hel");
        assert_eq!(conn.read(&mut buf).await.unwrap(), 2);
        assert_eq!(&buf[..2], b"lo");
        // replay 尽，切换到底层 IO——绝不能在这里报 EOF。
        let mut rest = Vec::new();
        conn.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b" world");
    }

    #[tokio::test]
    async fn write_passthrough() {
        let (mut far, near) = tokio::io::duplex(64);
        let mut conn = MuxConn::new(Bytes::new(), near);
        conn.write_all(b"ping").await.unwrap();
        conn.flush().await.unwrap();
        let mut buf = [0u8; 4];
        far.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
    }

    #[tokio::test]
    async fn into_parts_returns_unread_replay() {
        let (_far, near) = tokio::io::duplex(64);
        let mut conn = MuxConn::new(Bytes::from_static(b"abcdef"), near);
        let mut buf = [0u8; 2];
        conn.read_exact(&mut buf).await.unwrap();
        let (replay, _io) = conn.into_parts();
        assert_eq!(&replay[..], b"cdef");
        // get_ref/get_mut 可用性冒烟。
        let (_far2, near2) = tokio::io::duplex(8);
        let mut conn = MuxConn::new(Bytes::new(), near2);
        let _: &tokio::io::DuplexStream = conn.get_ref();
        let _: &mut tokio::io::DuplexStream = conn.get_mut();
    }
}
```

`lib.rs` 追加 `mod conn; pub use conn::MuxConn;`。

- [ ] **Step 2: 运行确认失败**

Run: `cargo test conn::`
期望：FAIL。

- [ ] **Step 3: 实现**

```rust
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A matched connection: replays the sniffed bytes first, then reads
/// straight from the underlying IO. Writes pass through untouched.
///
/// Go 版"TLS 类型断言失败导致 http.Request.TLS 缺失"的痛点在这里用
/// [`MuxConn::into_parts`] 显式解包解决。
#[derive(Debug)]
pub struct MuxConn<IO> {
    replay: Bytes,
    io: IO,
}

impl<IO> MuxConn<IO> {
    pub(crate) fn new(replay: Bytes, io: IO) -> Self {
        MuxConn { replay, io }
    }

    /// Borrow the underlying IO.
    pub fn get_ref(&self) -> &IO {
        &self.io
    }

    /// Mutably borrow the underlying IO.
    pub fn get_mut(&mut self) -> &mut IO {
        &mut self.io
    }

    /// Unwrap into the not-yet-replayed sniff bytes and the underlying IO.
    pub fn into_parts(self) -> (Bytes, IO) {
        (self.replay, self.io)
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for MuxConn<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.replay.is_empty() {
            let n = self.replay.len().min(buf.remaining());
            buf.put_slice(&self.replay[..n]);
            self.replay.advance(n);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for MuxConn<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

/// tonic `serve_with_incoming` 的 bound 需要；`IO: Connected` 时转发
/// connect_info（设计文档 §6）。
#[cfg(feature = "tonic")]
impl<IO: tonic::transport::server::Connected> tonic::transport::server::Connected
    for MuxConn<IO>
{
    type ConnectInfo = IO::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.io.connect_info()
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test conn::` 以及 `cargo check --features tonic`
期望：PASS（3 个测试）；feature 编译通过。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets --all-features -- -D warnings
git add src/conn.rs src/lib.rs
git commit -m "feat: MuxConn replay wrapper with optional tonic Connected impl"
```

### Task 15: listener.rs — MuxListener

关闭语义（设计文档 §4）：mux 关闭后 `accept()` 返回 `Err(io::Error)`（内含 `ServerClosed`，可 downcast）；作为 `Stream` 则终止（`None`，让 tonic 优雅收尾）；关闭时排队未取走的连接被排空丢弃（drop 即关闭底层 socket）。

**Files:**
- Create: `src/listener.rs`
- Modify: `src/lib.rs`

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ServerClosed;
    use bytes::Bytes;
    use tokio::io::DuplexStream;
    use tokio_util::sync::CancellationToken;

    fn pair(cap: usize) -> (tokio::sync::mpsc::Sender<crate::MuxConn<DuplexStream>>, MuxListener<DuplexStream>) {
        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(cap);
        (tx, MuxListener::new(rx, cancel))
    }

    fn dummy_conn() -> crate::MuxConn<DuplexStream> {
        let (_far, near) = tokio::io::duplex(8);
        crate::MuxConn::new(Bytes::new(), near)
    }

    #[tokio::test]
    async fn accept_delivers_queued_conn() {
        let (tx, mut l) = pair(4);
        tx.send(dummy_conn()).await.unwrap();
        assert!(l.accept().await.is_ok());
    }

    /// 所有 sender 掉光（serve 退出）→ accept 报 ServerClosed。
    #[tokio::test]
    async fn accept_errors_when_senders_dropped() {
        let (tx, mut l) = pair(4);
        drop(tx);
        let err = l.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }

    /// 取消令牌触发 → accept 报 ServerClosed，且排队连接被排空关闭。
    #[tokio::test]
    async fn cancel_drains_queue_and_errors() {
        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut l = MuxListener::new(rx, cancel.clone());

        let (mut far, near) = tokio::io::duplex(8);
        tx.send(crate::MuxConn::new(Bytes::new(), near)).await.unwrap();
        cancel.cancel();

        let err = l.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
        // 排队连接已被 drop → 对端读到 EOF。
        use tokio::io::AsyncReadExt;
        let mut buf = [0u8; 1];
        assert_eq!(far.read(&mut buf).await.unwrap(), 0);
    }

    /// Stream 语义：正常产出 Ok 项，关闭后终止（None）。
    #[tokio::test]
    async fn stream_yields_then_terminates() {
        use futures_core::Stream;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut l = MuxListener::new(rx, cancel.clone());
        tx.send(dummy_conn()).await.unwrap();

        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(matches!(item, Some(Ok(_))));

        cancel.cancel();
        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(item.is_none());

        // sender 掉光同样终止。
        let (tx2, rx2) = tokio::sync::mpsc::channel::<crate::MuxConn<DuplexStream>>(1);
        let mut l2 = MuxListener::new(rx2, CancellationToken::new());
        drop(tx2);
        let item = std::future::poll_fn(|cx| Pin::new(&mut l2).poll_next(cx)).await;
        assert!(item.is_none());
    }

    /// 等待中的 accept 在 cancel 时被唤醒（而非永久挂起）。
    #[tokio::test]
    async fn pending_accept_woken_by_cancel() {
        let cancel = CancellationToken::new();
        let (_tx, rx) = tokio::sync::mpsc::channel::<crate::MuxConn<DuplexStream>>(1);
        let mut l = MuxListener::new(rx, cancel.clone());
        let h = tokio::spawn(async move { l.accept().await });
        tokio::task::yield_now().await;
        cancel.cancel();
        assert!(h.await.unwrap().is_err());
    }
}
```

`lib.rs` 追加 `mod listener; pub use listener::MuxListener;`。

- [ ] **Step 2: 运行确认失败**

Run: `cargo test listener::`
期望：FAIL。

- [ ] **Step 3: 实现**

```rust
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::conn::MuxConn;
use crate::error::server_closed_err;

/// Virtual listener for one route. Obtain from
/// [`CMux::route`](crate::CMux::route).
///
/// Implements `Stream<Item = io::Result<MuxConn<IO>>>`, 可直接喂给
/// tonic `serve_with_incoming` / hyper / axum；也提供 [`accept`] 风格 API。
/// mux 关闭后：`accept()` 返回内含 [`ServerClosed`](crate::ServerClosed)
/// 的 `io::Error`；作为 Stream 则终止。
///
/// 排空是惰性的：关闭后排队连接在**下一次** `accept()`/poll 时被关闭；
/// 若关闭后既不 poll 也不 drop 本 listener，排队 socket 会保持打开。
///
/// [`accept`]: MuxListener::accept
pub struct MuxListener<IO> {
    rx: mpsc::Receiver<MuxConn<IO>>,
    cancel: CancellationToken,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl<IO> MuxListener<IO> {
    pub(crate) fn new(rx: mpsc::Receiver<MuxConn<IO>>, cancel: CancellationToken) -> Self {
        let cancelled = Box::pin(cancel.clone().cancelled_owned());
        MuxListener { rx, cancel, cancelled }
    }

    /// Accept the next matched connection.
    pub async fn accept(&mut self) -> io::Result<MuxConn<IO>> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                self.drain();
                Err(server_closed_err())
            }
            conn = self.rx.recv() => conn.ok_or_else(server_closed_err),
        }
    }

    /// 关闭后排空队列：drop 掉排队连接即关闭其底层 socket
    /// （对齐 Go Serve defer 的 drain 逻辑）。
    fn drain(&mut self) {
        while self.rx.try_recv().is_ok() {}
    }
}

impl<IO> Stream for MuxListener<IO> {
    type Item = io::Result<MuxConn<IO>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            self.drain();
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(conn)) => Poll::Ready(Some(Ok(conn))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<IO> std::fmt::Debug for MuxListener<IO> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MuxListener").finish_non_exhaustive()
    }
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test listener::`
期望：PASS（5 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/listener.rs src/lib.rs
git commit -m "feat: MuxListener with accept(), Stream impl and close/drain semantics"
```

---

## Chunk 6: 运行时（下）— CMux 主体

### Task 16: mux.rs（一）— CMux 骨架、route、serve 主循环、每连接匹配任务

**Files:**
- Create: `src/mux.rs`
- Modify: `src/lib.rs`

- [ ] **Step 1: 写失败测试（mux.rs 底部；本任务先只覆盖 happy path）**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::MatchResult;
    use crate::matchers::{Any, Http1Fast};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// 有限来源一旦耗尽，serve 立即返回 Ok 并取消在途嗅探——这是正确的
    /// 关闭语义，但意味着测试里"iter 单连接"的来源会在嗅探任务被 poll
    /// 之前就触发取消（当前线程运行时下必然发生，不是竞态）。
    /// 所以测试来源必须尾随 pending 保活。
    fn incoming_from(
        conns: Vec<io::Result<tokio::io::DuplexStream>>,
    ) -> impl Stream<Item = io::Result<tokio::io::DuplexStream>> {
        use tokio_stream::StreamExt as _;
        tokio_stream::iter(conns).chain(tokio_stream::pending())
    }

    /// 单路由 Any：连接原样送达，嗅探字节可回放。
    #[tokio::test]
    async fn serve_routes_any() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());

        client.write_all(b"hello").await.unwrap();
        let mut conn = anyl.accept().await.unwrap();
        // Any 不消费字节也不 NeedMore：缓冲可能为空，直接从底层读也要通。
        let mut buf = [0u8; 5];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
    }

    /// 注册顺序即优先级：两个都能命中时，先注册者赢。
    #[tokio::test]
    async fn priority_follows_registration_order() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        let mut first = mux.route(Http1Fast::new());
        let mut second = mux.route(Any);
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let mut conn = first.accept().await.unwrap();
        // 嗅探字节完整回放。
        let mut buf = [0u8; 4];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"GET ");
        // 关闭后 second 路由报 ServerClosed。
        handle.close();
        assert!(second.accept().await.is_err());
    }

    /// NeedMore 的匹配器读走多段字节后 Unmatched，
    /// 下一个路由在同一份累积缓冲上从头判定。
    #[tokio::test]
    async fn fallthrough_replays_full_buffer() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        // 要求至少 10 字节才肯放弃的匹配器。
        let _greedy = mux.route(|data: &[u8], _eof: bool| {
            if data.len() < 10 {
                MatchResult::NeedMore { emit: None }
            } else {
                MatchResult::Unmatched
            }
        });
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());

        client.write_all(b"0123").await.unwrap();
        client.write_all(b"456789AB").await.unwrap();
        let mut conn = anyl.accept().await.unwrap();
        let mut buf = [0u8; 12];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"0123456789AB");
    }

    /// emit 字节由 mux 代写回客户端。
    #[tokio::test]
    async fn emit_written_back_to_client() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        let mut emitted = false;
        let mut anyl = mux.route(move |data: &[u8], _eof: bool| {
            if !emitted && !data.is_empty() {
                emitted = true;
                return MatchResult::NeedMore {
                    emit: Some(bytes::Bytes::from_static(b"SRV")),
                };
            }
            if data.len() >= 2 {
                MatchResult::Matched
            } else {
                MatchResult::NeedMore { emit: None }
            }
        });
        tokio::spawn(mux.serve());

        client.write_all(b"x").await.unwrap();
        let mut buf = [0u8; 3];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"SRV");
        client.write_all(b"y").await.unwrap();
        assert!(anyl.accept().await.is_ok());
    }

    /// TcpListener 入口冒烟 + peer_addr 传递给 NotMatched 由 Task 17 测。
    #[tokio::test]
    async fn tcp_entry_point() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client.write_all(b"hi").await.unwrap();
        let mut conn = anyl.accept().await.unwrap();
        let mut buf = [0u8; 2];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi");
        handle.close();
    }
}
```

`lib.rs` 追加 `mod mux; pub use mux::{CMux, CmuxHandle};`。

- [ ] **Step 2: 运行确认失败**

Run: `cargo test mux::`
期望：FAIL。

- [ ] **Step 3: 实现骨架**

```rust
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::BytesMut;
use futures_core::Stream;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::conn::MuxConn;
use crate::error::{is_transient_accept, CmuxError};
use crate::listener::MuxListener;
use crate::matcher::{MatchResult, Matcher};

/// 单次 socket 读的 chunk 起步大小（设计文档 §4）。
const READ_CHUNK: usize = 1024;
/// 每路由投递通道默认容量（对齐 Go bufLen）。
const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

/// 匹配器原型：注册的是可克隆原型，每个新连接克隆出私有实例。
trait MatcherProto: Send {
    fn instantiate(&self) -> Box<dyn Matcher>;
}

impl<M: Matcher + Clone> MatcherProto for M {
    fn instantiate(&self) -> Box<dyn Matcher> {
        Box::new(self.clone())
    }
}

struct Route<IO> {
    proto: Box<dyn MatcherProto>,
    tx: mpsc::Sender<MuxConn<IO>>,
}

type Incoming<IO> =
    Pin<Box<dyn Stream<Item = io::Result<(IO, Option<SocketAddr>)>> + Send + 'static>>;

/// Connection multiplexer. See the crate docs for the full usage story.
pub struct CMux<IO> {
    incoming: Incoming<IO>,
    routes: Vec<Route<IO>>,
    cancel: CancellationToken,
    on_error: Box<dyn FnMut(&CmuxError) -> bool + Send>,
    sniff_timeout: Option<Duration>,
    channel_capacity: usize,
}

/// Cloneable handle for closing the mux from outside `serve()`
/// (Go `m.Close()` 对应物)。
#[derive(Debug, Clone)]
pub struct CmuxHandle {
    cancel: CancellationToken,
}

impl CmuxHandle {
    /// Stop the mux: accept 循环停止并释放根 listener，在途匹配立即中止，
    /// 各 MuxListener 转入关闭态，排队连接被关闭。幂等。
    pub fn close(&self) {
        self.cancel.cancel();
    }
}

impl CMux<TcpStream> {
    /// 最常用入口：多路复用一个 TCP 监听器。
    pub fn new(listener: TcpListener) -> Self {
        struct TcpIncoming(TcpListener);
        impl Stream for TcpIncoming {
            type Item = io::Result<(TcpStream, Option<SocketAddr>)>;
            fn poll_next(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                match self.0.poll_accept(cx) {
                    Poll::Ready(Ok((stream, addr))) => Poll::Ready(Some(Ok((stream, Some(addr))))),
                    Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
                    Poll::Pending => Poll::Pending,
                }
            }
        }
        Self::from_boxed(Box::pin(TcpIncoming(listener)))
    }
}

impl<IO> CMux<IO>
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    /// 通用入口：任意连接流（`MuxListener` 自身即合法输入 → 递归 mux）。
    pub fn from_incoming<S>(incoming: S) -> Self
    where
        S: Stream<Item = io::Result<IO>> + Send + 'static,
    {
        struct WithoutAddr<S>(Pin<Box<S>>);
        impl<S, IO> Stream for WithoutAddr<S>
        where
            S: Stream<Item = io::Result<IO>>,
        {
            type Item = io::Result<(IO, Option<SocketAddr>)>;
            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.0
                    .as_mut()
                    .poll_next(cx)
                    .map(|opt| opt.map(|res| res.map(|io| (io, None))))
            }
        }
        Self::from_boxed(Box::pin(WithoutAddr(Box::pin(incoming))))
    }

    fn from_boxed(incoming: Incoming<IO>) -> Self {
        CMux {
            incoming,
            routes: Vec::new(),
            cancel: CancellationToken::new(),
            on_error: Box::new(|_| true),
            sniff_timeout: None,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
        }
    }

    /// 注册一个路由，返回其虚拟 listener。**注册顺序即优先级**。
    /// 多匹配器 OR 语义用 [`MatcherExt::or`](crate::MatcherExt::or) 组合。
    pub fn route<M: Matcher + Clone>(&mut self, matcher: M) -> MuxListener<IO> {
        let (tx, rx) = mpsc::channel(self.channel_capacity);
        self.routes.push(Route { proto: Box::new(matcher), tx });
        MuxListener::new(rx, self.cancel.clone())
    }

    /// 整个匹配阶段的绝对期限。**默认无超时**（对齐 Go noTimeout）。
    ///
    /// 生产环境建议显式设置：默认值下，(a) 客户端建连后一字节不发会无限期
    /// 占用匹配 task 与 fd；(b) HTTP/2 header 匹配器无字节上限，恶意
    /// CONTINUATION 流可让嗅探缓冲无界增长。两者与 Go 行为一致（继承的
    /// 风险，非本设计新增）。
    pub fn sniff_timeout(&mut self, d: Duration) -> &mut Self {
        self.sniff_timeout = Some(d);
        self
    }

    /// 注册错误处理器：返回 `false` 令 `serve()` 退出并返回该错误。
    /// 返回 `true` 时：`NotMatched`/`Sniff` 继续服务；`Accept` 仅瞬时错误
    /// （含 EMFILE/ENFILE）继续。默认恒返回 `true`。
    pub fn on_error<F>(&mut self, handler: F) -> &mut Self
    where
        F: FnMut(&CmuxError) -> bool + Send + 'static,
    {
        self.on_error = Box::new(handler);
        self
    }

    /// 每路由投递通道容量（默认 1024，对齐 Go bufLen）。
    /// **须在 `route()` 之前调用**，只影响之后注册的路由。
    pub fn channel_capacity(&mut self, capacity: usize) -> &mut Self {
        assert!(capacity > 0, "channel_capacity must be > 0");
        self.channel_capacity = capacity;
        self
    }

    /// 获取关闭句柄（在 `serve()` 拿走所有权之前调用）。
    pub fn handle(&self) -> CmuxHandle {
        CmuxHandle { cancel: self.cancel.clone() }
    }

    /// 启动多路复用。阻塞直至关闭（`Ok(())`）或不可恢复错误（`Err`）。
    pub async fn serve(mut self) -> Result<(), CmuxError> {
        let cancel = self.cancel.clone();
        // serve 返回（或 CMux 未 serve 就被 drop——见 drop_guard 语义）时
        // 自动 cancel：listener 转关闭态、在途匹配中止、根 listener 释放。
        let _guard = cancel.clone().drop_guard();
        let (err_tx, mut err_rx) = mpsc::unbounded_channel::<CmuxError>();

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                Some(err) = err_rx.recv() => {
                    // NotMatched / Sniff：handler 返回 true 即继续。
                    if !(self.on_error)(&err) {
                        return Err(err);
                    }
                }
                item = next_incoming(&mut self.incoming) => match item {
                    Some(Ok((io, peer))) => {
                        let matchers: Vec<(Box<dyn Matcher>, mpsc::Sender<MuxConn<IO>>)> = self
                            .routes
                            .iter()
                            .map(|r| (r.proto.instantiate(), r.tx.clone()))
                            .collect();
                        tokio::spawn(sniff_conn(
                            io,
                            peer,
                            matchers,
                            self.sniff_timeout,
                            err_tx.clone(),
                            cancel.clone(),
                        ));
                    }
                    Some(Err(e)) => {
                        let err = CmuxError::Accept(e);
                        let keep = (self.on_error)(&err);
                        // 两段式判定（对齐 Go handleErr）：handler 说继续
                        // 还要过瞬时判定这一关。
                        let transient = matches!(&err, CmuxError::Accept(e) if is_transient_accept(e));
                        if !keep || !transient {
                            return Err(err);
                        }
                    }
                    // 来源耗尽（根 listener 关闭）：等同 close。
                    None => return Ok(()),
                },
            }
        }
    }
}

async fn next_incoming<IO>(
    incoming: &mut Incoming<IO>,
) -> Option<io::Result<(IO, Option<SocketAddr>)>> {
    std::future::poll_fn(|cx| incoming.as_mut().poll_next(cx)).await
}

/// 每连接匹配任务：外层被 CancellationToken 包住，关闭时立即中止
/// （drop io = 关闭连接；有意差异：Go 是"跑完再丢弃"）。
async fn sniff_conn<IO>(
    io: IO,
    peer: Option<SocketAddr>,
    matchers: Vec<(Box<dyn Matcher>, mpsc::Sender<MuxConn<IO>>)>,
    timeout: Option<Duration>,
    err_tx: mpsc::UnboundedSender<CmuxError>,
    cancel: CancellationToken,
) where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {}
        _ = do_sniff(io, peer, matchers, timeout, err_tx) => {}
    }
}

async fn do_sniff<IO>(
    mut io: IO,
    peer: Option<SocketAddr>,
    matchers: Vec<(Box<dyn Matcher>, mpsc::Sender<MuxConn<IO>>)>,
    timeout: Option<Duration>,
    err_tx: mpsc::UnboundedSender<CmuxError>,
) where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // 绝对期限：匹配开始前定一次（对齐 Go SetReadDeadline 一次的行为）。
    let deadline = timeout.map(|d| tokio::time::Instant::now() + d);
    let mut buf = BytesMut::with_capacity(READ_CHUNK);
    let mut eof = false;

    for (mut matcher, tx) in matchers {
        loop {
            match matcher.advance(&buf, eof) {
                MatchResult::Matched => {
                    // 期限解除：交给协议服务器的连接不受嗅探期限影响
                    // （tokio 下期限本就只作用于本函数的读，天然成立）。
                    let conn = MuxConn::new(buf.freeze(), io);
                    // 接收端已被用户 drop → conn 随之 drop（关闭连接）。
                    let _ = tx.send(conn).await;
                    return;
                }
                MatchResult::Unmatched => break,
                MatchResult::NeedMore { emit } => {
                    if eof {
                        // 顺序敏感：eof 后丢弃 emit、视为 Unmatched
                        // （回写既无意义又污染连接，设计文档 §4/§5）。
                        break;
                    }
                    if let Some(bytes) = emit {
                        if let Err(e) = write_emit(&mut io, &bytes).await {
                            let _ = err_tx.send(CmuxError::Sniff(e));
                            return;
                        }
                    }
                    buf.reserve(READ_CHUNK);
                    let read = match deadline {
                        Some(dl) => match tokio::time::timeout_at(dl, io.read_buf(&mut buf)).await {
                            Err(_elapsed) => {
                                // 期限到 → 不再读 socket，此后所有匹配器
                                // 以 eof=true 收尾判定。
                                eof = true;
                                continue;
                            }
                            Ok(r) => r,
                        },
                        None => io.read_buf(&mut buf).await,
                    };
                    match read {
                        Ok(0) => eof = true,
                        Ok(_) => {}
                        Err(e) => {
                            let _ = err_tx.send(CmuxError::Sniff(e));
                            return;
                        }
                    }
                }
            }
        }
    }

    // 全部路由未命中：关闭连接（drop io），上报 NotMatched。
    drop(io);
    let _ = err_tx.send(CmuxError::NotMatched { peer_addr: peer });
}

async fn write_emit<IO: AsyncWrite + Unpin>(io: &mut IO, bytes: &[u8]) -> io::Result<()> {
    io.write_all(bytes).await?;
    io.flush().await
}
```

- [ ] **Step 4: 运行确认通过**

Run: `cargo test mux::`
期望：PASS（5 个测试）。

- [ ] **Step 5: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/mux.rs src/lib.rs
git commit -m "feat: CMux core with serve loop and per-connection sniffing task"
```

### Task 17: mux.rs（二）— 错误处理路径

**Files:**
- Modify: `src/mux.rs`（只加测试——实现已在 Task 16 落地，本任务验证行为并补漏）

- [ ] **Step 1: 写失败/验证测试（追加进 tests 模块）**

```rust
    use crate::error::CmuxError;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// 全部路由未命中：连接关闭，handler 收到 NotMatched（含 peer_addr），
    /// 返回 true 时 serve 继续服务后续连接。
    #[tokio::test]
    async fn not_matched_reports_and_continues() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let (seen_tx, mut seen_rx) = tokio::sync::mpsc::unbounded_channel();
        mux.on_error(move |e| {
            if let CmuxError::NotMatched { peer_addr } = e {
                seen_tx.send(peer_addr.is_some()).unwrap();
            }
            true
        });
        let mut h1 = mux.route(Http1Fast::new());
        tokio::spawn(mux.serve());

        // 第一个连接：垃圾字节 → NotMatched → 被关闭（读到 EOF）。
        let mut c1 = tokio::net::TcpStream::connect(addr).await.unwrap();
        c1.write_all(&[0x01, 0x02, 0x03]).await.unwrap();
        c1.shutdown().await.unwrap(); // 触发 eof，让 Http1Fast 尽快 Unmatched
        assert!(seen_rx.recv().await.unwrap(), "peer_addr should be Some");
        let mut buf = [0u8; 1];
        assert_eq!(c1.read(&mut buf).await.unwrap(), 0, "conn must be closed");

        // 第二个连接照常服务。
        let mut c2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        c2.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        assert!(h1.accept().await.is_ok());
    }

    /// handler 返回 false → serve() 返回触发退出的那个错误（有意差异：
    /// Go 返回的是随后 Accept 的失败）。
    #[tokio::test]
    async fn handler_false_exits_serve_with_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        mux.on_error(|_| false);
        let _r = mux.route(Http1Fast::new());
        let serve = tokio::spawn(mux.serve());

        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(b"nope").await.unwrap();
        c.shutdown().await.unwrap();

        let result = serve.await.unwrap();
        assert!(matches!(result, Err(CmuxError::NotMatched { .. })));
    }

    /// Accept 瞬时错误（ConnectionReset）：handler true → 继续；
    /// 非瞬时错误：即使 handler true 也退出。
    #[tokio::test]
    async fn accept_error_transient_gate() {
        // 瞬时 → 跳过错误项继续消费后续连接。
        let (mut client, server) = tokio::io::duplex(64);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let mut mux = CMux::from_incoming(incoming_from(vec![
            Err(io::Error::from(io::ErrorKind::ConnectionReset)),
            Ok(server),
        ]));
        mux.on_error(move |e| {
            assert!(matches!(e, CmuxError::Accept(_)));
            calls2.fetch_add(1, Ordering::SeqCst);
            true
        });
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());
        client.write_all(b"x").await.unwrap();
        assert!(anyl.accept().await.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // 非瞬时 → serve 返回 Err(Accept)（pending 尾巴不影响：错误在前）。
        let mut mux = CMux::from_incoming(incoming_from(vec![Err(io::Error::from(
            io::ErrorKind::PermissionDenied,
        ))]));
        mux.on_error(|_| true);
        let _l = mux.route(Any);
        let result = mux.serve().await;
        assert!(matches!(result, Err(CmuxError::Accept(_))));
    }
```

- [ ] **Step 2: 运行**

Run: `cargo test mux::`
期望：全 PASS（Task 16 实现已覆盖这些路径；若有 FAIL，按测试修实现——测试为准）。

- [ ] **Step 3: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/mux.rs
git commit -m "test: error-handler paths (NotMatched, handler=false, transient accept gate)"
```

### Task 18: mux.rs（三）— sniff_timeout 与关闭语义

**Files:**
- Modify: `src/mux.rs`（追加测试；如实现有缺按测试修）

- [ ] **Step 1: 写测试（追加进 tests 模块）**

```rust
    use crate::error::ServerClosed;
    use std::time::Duration;

    /// 超时语义（TestTimeout 的单测版）：期限到 → 未判定的匹配器以
    /// eof=true 收尾，Http1Fast 让位，Any 兜住。
    #[tokio::test]
    async fn sniff_timeout_forces_eof_fallthrough() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        mux.sniff_timeout(Duration::from_millis(200));
        let mut h1 = mux.route(Http1Fast::new());
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());

        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        // 一字节不发。期限前谁都不该拿到连接。
        assert!(
            tokio::time::timeout(Duration::from_millis(100), anyl.accept()).await.is_err(),
            "accepted too fast"
        );
        // 期限后 Any 兜住。
        let conn = tokio::time::timeout(Duration::from_secs(2), anyl.accept())
            .await
            .expect("deadline")
            .expect("accept");
        drop(conn);
        // Http1 路由什么都没有。
        assert!(
            tokio::time::timeout(Duration::from_millis(50), h1.accept()).await.is_err()
        );
    }

    /// close()：serve 返回 Ok(())、listener 报 ServerClosed、幂等。
    #[tokio::test]
    async fn close_is_clean_and_idempotent() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        let handle = mux.handle();
        let serve = tokio::spawn(mux.serve());

        handle.close();
        handle.close(); // 幂等
        assert_eq!(serve.await.unwrap().ok(), Some(()));
        let err = anyl.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }

    /// close 排空排队连接（Go drain 逻辑）：已投递未取走的连接被关闭。
    #[tokio::test]
    async fn close_drains_queued_connections() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client.write_all(b"x").await.unwrap();
        // 等连接进入路由队列（Any 立即命中，无需更多字节）。
        tokio::time::sleep(Duration::from_millis(100)).await;
        handle.close();

        // accept 报错并顺手排空队列 → 客户端读到 EOF。
        assert!(anyl.accept().await.is_err());
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
            .await
            .expect("closed in time")
            .unwrap();
        assert_eq!(n, 0, "queued connection must be closed on drain");
    }

    /// 在途匹配立即中止（有意差异：Go 跑完再丢弃）：close 后嗅探中的
    /// 连接被关闭，不会投递。
    #[tokio::test]
    async fn close_aborts_inflight_sniffing() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let mut h1 = mux.route(Http1Fast::new()); // 无输入 → 永远 NeedMore
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await; // 进入嗅探
        handle.close();
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
            .await
            .expect("aborted in time")
            .unwrap();
        assert_eq!(n, 0);
        assert!(h1.accept().await.is_err());
    }

    /// 未 serve 就 drop CMux：等同 close（Drop guard）。
    #[tokio::test]
    async fn drop_without_serve_closes_listeners() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        drop(mux);
        let err = anyl.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }
```

- [ ] **Step 2: 运行确认全部通过**

Run: `cargo test mux::`
期望：PASS（Task 16-18 共 13 个测试）。

说明：`drop_without_serve_closes_listeners` 无需新增实现——未 serve 就
drop `CMux` 时全部 `Route.tx` 掉光，`accept()` 经 senders-dropped 路径
（`rx.recv()` 返回 `None`）返回 `ServerClosed`，通道关闭本身就实现了
"drop 等同 close"的语义；serve 生命周期内的取消由其局部 `_guard` 覆盖。
若此测试意外 FAIL，才需要排查（不要盲加 DropGuard 字段）。

- [ ] **Step 3: 全量回归**

Run: `cargo test`
期望：全部 PASS。

- [ ] **Step 4: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add src/mux.rs
git commit -m "feat: sniff timeout and close semantics (drain, abort in-flight, drop guard)"
```

---

## Chunk 7: 移植 Go 集成测试

移植对照表（`~/taosdata/project/go/src/cmux/cmux_test.go`）：

| Go 用例 | Rust 测试 | 所在任务 |
|---|---|---|
| TestRead | `port_go::test_read` | 20 |
| TestAny | `port_go::test_any` | 20 |
| TestMultipleMatchers | `port_go::test_multiple_matchers` | 20 |
| TestHTTP2 | `port_go::test_http2` | 20 |
| TestHTTP2MatchHeaderField(+Prefix) | `port_go::test_http2_header_field(_prefix)` | 20 |
| （Go 无，spec §8 要求）SendSettings 行为 | `port_go::test_http2_send_settings(_one_shot)` | 20 |
| （Go 无，spec §8 新增）END_HEADERS 兜底 | `port_go::test_http2_fallthrough_absent_header` | 20 |
| TestHTTPGoRPC | `port_go::test_http_go_rpc` | 21 |
| TestErrorHandler | `port_go::test_error_handler` | 21 |
| TestTimeout | `port_go::test_timeout` | 21 |
| TestClose | `port_go::test_close` | 21 |
| TestListenerClose | `port_go::test_listener_close` | 21 |
| （bench_test.go 派生）并发多连接 | `port_go::test_concurrent_mixed_clients` | 21 |
| （example_recursive 派生）递归 mux | `port_go::test_recursive_mux` | 21 |
| TestTLS | `tls::test_tls_and_plain_share_port` | 22 |

spec §8 清单里另有两项由单测覆盖（不在本 chunk，防对照时误判缺失）：
"HTTP1Fast 优先级顺序" → `mux::priority_follows_registration_order`（Task 16）；
"Close 含排队连接 drain" → `listener::cancel_drains_queue_and_errors`（Task 15）
与 `mux::close_drains_queued_connections`（Task 18）。

### Task 19: tests/support/mod.rs — 集成测试共用件

**Files:**
- Create: `tests/support/mod.rs`

- [ ] **Step 1: 实现（无独立测试，编译即验证；被后续任务消费）**

```rust
//! 集成测试共用件：h2 帧构造、迷你 HPACK 编码、迷你 HTTP/1 与 echo
//! 服务器/客户端。只做测试需要的最小实现。
#![allow(dead_code)] // 各测试文件按需取用

use std::net::SocketAddr;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_cmux::MuxListener;

pub const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub const END_HEADERS: u8 = 0x4;
pub const END_STREAM: u8 = 0x1;
/// 空的服务端 SETTINGS 帧的线上字节。
pub const SERVER_SETTINGS_WIRE: [u8; 9] = [0, 0, 0, 0x04, 0, 0, 0, 0, 0];

pub fn h2_frame(typ: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut f = vec![
        (len >> 16) as u8,
        (len >> 8) as u8,
        len as u8,
        typ,
        flags,
        (stream_id >> 24) as u8 & 0x7f,
        (stream_id >> 16) as u8,
        (stream_id >> 8) as u8,
        stream_id as u8,
    ];
    f.extend_from_slice(payload);
    f
}

/// HPACK 字面量（不索引、新名字、不用 Huffman）：测试够用。
pub fn hpack_literal(name: &str, value: &str) -> Vec<u8> {
    assert!(name.len() < 127 && value.len() < 127);
    let mut b = vec![0x00, name.len() as u8];
    b.extend_from_slice(name.as_bytes());
    b.push(value.len() as u8);
    b.extend_from_slice(value.as_bytes());
    b
}

pub fn h2_headers(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
    let frag: Vec<u8> = fields.iter().flat_map(|(n, v)| hpack_literal(n, v)).collect();
    h2_frame(0x1, flags, 1, &frag)
}

pub fn h2_settings(ack: bool) -> Vec<u8> {
    h2_frame(0x4, if ack { 0x1 } else { 0 }, 0, &[])
}

/// preface + 单个 HEADERS 帧的完整开场。
pub fn h2_client_bytes(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
    let mut w = H2_PREFACE.to_vec();
    w.extend_from_slice(&h2_headers(fields, flags));
    w
}

/// 极简 HTTP/1 responder：读到空行，回 200 + "http1"，关连接。
pub async fn serve_http1_conn<IO: AsyncRead + AsyncWrite + Unpin>(mut conn: IO) {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match conn.read(&mut byte).await {
            Ok(0) | Err(_) => return,
            Ok(_) => buf.push(byte[0]),
        }
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let _ = conn
        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhttp1")
        .await;
}

/// 消费一个路由 listener 的 HTTP/1 服务器。
pub fn spawn_http1_server<IO>(mut l: MuxListener<IO>)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok(conn) = l.accept().await {
            tokio::spawn(serve_http1_conn(conn));
        }
    });
}

/// 极简 HTTP/1 GET，断言 200 + body "http1"。
pub async fn http1_get_ok(addr: SocketAddr) {
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    assert_http1_ok(&mut c).await;
}

/// 分段发送版：先发 "P" 再发剩余（构造 or() 组合器里第一个匹配器
/// NeedMore → Unmatched → 第二个命中的关键路径）。
pub async fn http1_post_ok_staged(addr: SocketAddr) {
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"P").await.unwrap();
    c.flush().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    c.write_all(b"OST / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    assert_http1_ok(&mut c).await;
}

async fn assert_http1_ok(c: &mut TcpStream) {
    let mut resp = Vec::new();
    c.read_to_end(&mut resp).await.unwrap();
    let s = String::from_utf8_lossy(&resp);
    assert!(s.starts_with("HTTP/1.1 200"), "unexpected response: {s}");
    assert!(s.ends_with("http1"), "unexpected body: {s}");
}

/// 极简 "RPC"（对应 Go net/rpc 的角色）：4 字节请求原样回显。
pub fn spawn_echo4_server<IO>(mut l: MuxListener<IO>)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok(mut conn) = l.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4];
                if conn.read_exact(&mut buf).await.is_ok() {
                    let _ = conn.write_all(&buf).await;
                }
            });
        }
    });
}

pub async fn echo4_roundtrip(addr: SocketAddr) {
    let mut c = TcpStream::connect(addr).await.unwrap();
    let req = [0xde, 0xad, 0xbe, 0xef];
    c.write_all(&req).await.unwrap();
    let mut resp = [0u8; 4];
    c.read_exact(&mut resp).await.unwrap();
    assert_eq!(req, resp);
}

/// 断言连接接下来读出的字节以 expected 开头。
pub async fn assert_reads_prefix<IO: AsyncRead + Unpin>(conn: &mut IO, expected: &[u8]) {
    let mut buf = vec![0u8; expected.len()];
    conn.read_exact(&mut buf).await.unwrap();
    assert_eq!(buf, expected);
}

/// 单连接 duplex 来源，尾随 pending 保活。
/// 有限来源耗尽 = 根 listener 关闭 = serve 立即返回并取消在途嗅探
/// （正确语义，但会让"iter 单连接"式测试在嗅探前就被取消）。
pub fn single_duplex_incoming(
    server: tokio::io::DuplexStream,
) -> impl futures_core::Stream<Item = std::io::Result<tokio::io::DuplexStream>> {
    use tokio_stream::StreamExt as _;
    tokio_stream::iter([Ok(server)]).chain(tokio_stream::pending())
}
```

- [ ] **Step 2: 编译验证**

Run: `cargo check --tests`
期望：编译通过（`tests/support/mod.rs` 单独存在不会被编译，直到有测试文件 `mod support;`——本步先创建一个空的 `tests/port_go.rs` 只含 `mod support;` 让其参与编译）。

```rust
// tests/port_go.rs（占位，Task 20 充实）
mod support;
```

- [ ] **Step 3: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add tests
git commit -m "test: integration test support helpers"
```

### Task 20: tests/port_go.rs（一）— Read/Any/Multiple/HTTP2/HeaderField/SendSettings/兜底

**Files:**
- Modify: `tests/port_go.rs`

- [ ] **Step 1: 写测试**

```rust
mod support;

use std::time::Duration;

use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{
    Any, CMux, Http2, Http2HeaderField, Http2HeaderFieldPrefix,
    Http2HeaderFieldSendSettings, MatchResult, Matcher, MatcherExt,
};
// 注意：`Http1Fast` 与 `std::io` 到 Task 21 才用到，届时再加进 use，
// 否则本任务的 clippy -D warnings 门禁会因 unused_imports 失败。

/// TestRead：bogus 匹配器强制缓冲恰好 payload 长度；MuxConn 先回放
/// 缓冲再透传底层，且缓冲耗尽处不得误报 EOF。
#[tokio::test]
async fn test_read() {
    const PAYLOAD: &[u8] = b"hello world\r\n";
    const MULT: usize = 2;

    let (mut client, server) = tokio::io::duplex(256);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let _bogus = mux.route(|data: &[u8], _eof: bool| {
        if data.len() < PAYLOAD.len() {
            MatchResult::NeedMore { emit: None }
        } else {
            MatchResult::Unmatched
        }
    });
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    tokio::spawn(async move {
        client.write_all(&PAYLOAD.repeat(MULT)).await.unwrap();
        // client 随 task 结束 drop → 对端 EOF。
    });

    let mut conn = anyl.accept().await.unwrap();
    for _ in 0..MULT {
        let mut buf = [0u8; PAYLOAD.len()];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, PAYLOAD);
    }
    let mut buf = [0u8; 1];
    assert_eq!(conn.read(&mut buf).await.unwrap(), 0, "expected EOF");
}

/// TestAny。
#[tokio::test]
async fn test_any() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let httpl = mux.route(Any);
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);

    http1_get_ok(addr).await;
}

/// TestMultipleMatchers：OR 分组语义（unmatch, match, unmatch）。
#[tokio::test]
async fn test_multiple_matchers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let unmatch = |_: &[u8], _: bool| MatchResult::Unmatched;
    let matcher = |_: &[u8], _: bool| MatchResult::Matched;
    let unmatch2 = |_: &[u8], _: bool| MatchResult::Unmatched;

    let mut mux = CMux::new(listener);
    let lis = mux.route(unmatch.or(matcher).or(unmatch2));
    tokio::spawn(mux.serve());
    spawn_http1_server(lis);

    http1_get_ok(addr).await;
}

/// TestHTTP2：bogus 单字节匹配器先消费嗅探，Http2 仍完整回放 preface。
#[tokio::test]
async fn test_http2() {
    let (mut client, server) = tokio::io::duplex(256);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let _bogus = mux.route(|data: &[u8], _eof: bool| {
        if data.is_empty() {
            MatchResult::NeedMore { emit: None }
        } else {
            MatchResult::Unmatched
        }
    });
    let mut h2l = mux.route(Http2::new());
    tokio::spawn(mux.serve());

    tokio::spawn(async move {
        client.write_all(H2_PREFACE).await.unwrap();
    });

    let mut conn = h2l.accept().await.unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
    let mut buf = [0u8; 1];
    assert_eq!(conn.read(&mut buf).await.unwrap(), 0, "expected EOF");
}

/// testHTTP2MatchHeaderField 的参数化移植：值不匹配的变体注册在命中
/// 变体之前（走"值不匹配"路径），外加 bogus 单字节匹配器。
/// mk 用 `&'static str` 而非 `&str`：`Http2HeaderField::new` 是泛型 fn，
/// 其单态化实例满足不了 HRTB（`for<'a> Fn(&'a str, ...)`)——用 'static
/// 让 fn item 直接可传（调用点全是字面量）。
async fn run_h2_field_case<M: Matcher + Clone>(
    mk: impl Fn(&'static str, &'static str) -> M,
    header_value: &'static str,
    match_value: &'static str,
    not_match_value: &'static str,
) {
    let (mut client, server) = tokio::io::duplex(1024);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let _bogus = mux.route(|data: &[u8], _eof: bool| {
        if data.is_empty() {
            MatchResult::NeedMore { emit: None }
        } else {
            MatchResult::Unmatched
        }
    });
    let _no_match = mux.route(mk("name", not_match_value));
    let mut h2l = mux.route(mk("name", match_value));
    tokio::spawn(mux.serve());

    let bytes = h2_client_bytes(&[("name", header_value)], END_HEADERS | END_STREAM);
    tokio::spawn(async move {
        client.write_all(&bytes).await.unwrap();
        // 保持连接直到测试结束。
        std::future::pending::<()>().await;
    });

    let mut conn = tokio::time::timeout(Duration::from_secs(5), h2l.accept())
        .await
        .expect("matched route must accept in time")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
}

/// TestHTTP2MatchHeaderField。
#[tokio::test]
async fn test_http2_header_field() {
    run_h2_field_case(Http2HeaderField::new, "value", "value", "anothervalue").await;
}

/// TestHTTP2MatchHeaderFieldPrefix。
#[tokio::test]
async fn test_http2_header_field_prefix() {
    run_h2_field_case(
        Http2HeaderFieldPrefix::new,
        "application/grpc+proto",
        "application/grpc",
        "application/json",
    )
    .await;
}

/// SendSettings（spec §8 点名；Go 套件无直接用例）：客户端等到服务端
/// SETTINGS 才发 HEADERS（Java gRPC 行为）。
#[tokio::test]
async fn test_http2_send_settings() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let mut grpcl = mux.route(Http2HeaderFieldSendSettings::new(
        "content-type",
        "application/grpc",
    ));
    tokio::spawn(mux.serve());

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(H2_PREFACE).await.unwrap();
    client.write_all(&h2_settings(false)).await.unwrap();
    // 必须先收到服务端 SETTINGS 才继续（这正是 SendSettings 存在的意义）。
    let mut got = [0u8; 9];
    tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut got))
        .await
        .expect("server settings must arrive")
        .unwrap();
    assert_eq!(got, SERVER_SETTINGS_WIRE);
    client
        .write_all(&h2_headers(&[("content-type", "application/grpc")], END_HEADERS))
        .await
        .unwrap();

    let mut conn = tokio::time::timeout(Duration::from_secs(5), grpcl.accept())
        .await
        .expect("matched route must accept in time")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
}

/// 有意的良性差异：preface+SETTINGS+HEADERS 一次到齐 → 同一次 advance
/// 内判定，跳过 SETTINGS 回写（客户端不应看到任何服务端字节）。
/// 用 duplex 而非 TCP：单次 write_all 一次性可见，"一次到齐"的前提
/// 才是确定性的（TCP 上可能拆包，走合法的回写路径造成测试抖动）。
#[tokio::test]
async fn test_http2_send_settings_one_shot() {
    let (mut client, server) = tokio::io::duplex(1024);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let mut grpcl = mux.route(Http2HeaderFieldSendSettings::new(
        "content-type",
        "application/grpc",
    ));
    tokio::spawn(mux.serve());

    let mut oneshot = H2_PREFACE.to_vec();
    oneshot.extend_from_slice(&h2_settings(false));
    oneshot.extend_from_slice(&h2_headers(
        &[("content-type", "application/grpc")],
        END_HEADERS,
    ));
    client.write_all(&oneshot).await.unwrap();

    let _conn = tokio::time::timeout(Duration::from_secs(5), grpcl.accept())
        .await
        .expect("matched route must accept in time")
        .unwrap(); // 持有以防对端关闭
    // 客户端不应收到服务端 SETTINGS。
    let mut buf = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_millis(300), client.read(&mut buf)).await;
    assert!(read.is_err(), "client must not receive server bytes, got {buf:?}");
}

/// spec §8 新增（Go 套件没有）：首个 header 块不含目标名 → END_HEADERS
/// 处及时 Unmatched，落到下一路由。默认无嗅探超时——若 END_HEADERS
/// 判定缺失，本测试将超时失败而非静默通过。
#[tokio::test]
async fn test_http2_fallthrough_absent_header() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let _grpcl = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(&h2_client_bytes(&[("x-other", "1")], END_HEADERS))
        .await
        .unwrap();

    let mut conn = tokio::time::timeout(Duration::from_secs(5), anyl.accept())
        .await
        .expect("must fall through to Any at END_HEADERS")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
}
```

- [ ] **Step 2: 运行**

Run: `cargo test --test port_go`
期望：PASS（9 个测试）。若 `test_http2_fallthrough_absent_header` 超时，说明 §5 判定条件 1（END_HEADERS 未见目标名 → Unmatched）实现缺失——回 Task 13 修。

- [ ] **Step 3: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add tests/port_go.rs
git commit -m "test: port Go cmux tests (read/any/multiple/http2/header-field/send-settings)"
```

### Task 21: tests/port_go.rs（二）— GoRPC/ErrorHandler/Timeout/Close/并发/递归

**Files:**
- Modify: `tests/port_go.rs`（追加）

- [ ] **Step 1: 写测试（追加）**

先补两条 import（Task 20 刻意没加，见彼处注释）：文件顶部
`use tokio_cmux::{...}` 列表加入 `Http1Fast`，并新增 `use std::io;`
（`test_listener_close` 的 `io::Result` 用）。然后追加：

```rust
/// TestHTTPGoRPC：or(HTTP2, HTTP1Fast) + Any 兜底。三个客户端：
/// 普通 GET（or 的第二个匹配器命中）、分段 "P"+"OST..."（先让 HTTP2
/// NeedMore 再 Unmatched——or() 的 NeedMore 传递路径，spec §8 点名）、
/// 裸 RPC（全部未命中 → Any）。
#[tokio::test]
async fn test_http_go_rpc() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let httpl = mux.route(Http2::new().or(Http1Fast::new()));
    let rpcl = mux.route(Any);
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);
    spawn_echo4_server(rpcl);

    http1_get_ok(addr).await;
    http1_post_ok_staged(addr).await; // 关键：or() 内 NeedMore → 第二个命中
    echo4_roundtrip(addr).await;
}

/// TestErrorHandler：未命中连接被关闭，handler 收到 NotMatched。
#[tokio::test]
async fn test_error_handler() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let (err_tx, mut err_rx) = tokio::sync::mpsc::unbounded_channel();
    mux.on_error(move |e| {
        err_tx.send(matches!(e, tokio_cmux::CmuxError::NotMatched { .. })).unwrap();
        true
    });
    let httpl = mux.route(Http2::new().or(Http1Fast::new()));
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);

    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(&[0x01, 0x02, 0x03, 0x04]).await.unwrap();
    assert!(err_rx.recv().await.unwrap(), "expected NotMatched");
    // 连接被 mux 关闭。
    let mut buf = [0u8; 1];
    let n = tokio::time::timeout(Duration::from_secs(2), c.read(&mut buf))
        .await
        .expect("closed in time")
        .unwrap();
    assert_eq!(n, 0);

    // 后续连接照常服务。
    http1_get_ok(addr).await;
}

/// TestTimeout：客户端不发字节；期限前无路由命中，期限后 Any 兜住并
/// 响应 "any"，Http1 路由拿不到连接。
#[tokio::test]
async fn test_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    mux.sniff_timeout(Duration::from_millis(500));
    let mut http1 = mux.route(Http1Fast::new());
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    let any_task = tokio::spawn(async move {
        let mut conn = anyl.accept().await.unwrap();
        conn.write_all(b"any").await.unwrap();
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    // 期限前不应有响应。
    let mut buf = [0u8; 3];
    let early = tokio::time::timeout(Duration::from_millis(250), client.read_exact(&mut buf)).await;
    assert!(early.is_err(), "accepted too fast");
    // 期限后收到 any 路由的响应。
    tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut buf))
        .await
        .expect("timeout fallthrough must happen")
        .unwrap();
    assert_eq!(&buf, b"any");
    any_task.await.unwrap();
    // http1 路由什么都没有。
    assert!(
        tokio::time::timeout(Duration::from_millis(100), http1.accept()).await.is_err()
    );
}

/// TestClose。
#[tokio::test]
async fn test_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut mux = CMux::new(listener);
    let mut anyl = mux.route(Any);
    let handle = mux.handle();
    let serve = tokio::spawn(mux.serve());

    handle.close();
    assert!(serve.await.unwrap().is_ok());
    let err = anyl.accept().await.unwrap_err();
    assert!(err.get_ref().unwrap().is::<tokio_cmux::ServerClosed>());
}

/// TestListenerClose：根来源耗尽后，已投递连接要么被取走、要么被关闭。
#[tokio::test]
async fn test_listener_close() {
    let (tx, rx) = tokio::sync::mpsc::channel::<io::Result<tokio::io::DuplexStream>>(2);
    let mut mux = CMux::from_incoming(tokio_stream::wrappers::ReceiverStream::new(rx));
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    // 第一个连接正常通过。
    let (c1, s1) = tokio::io::duplex(64);
    tx.send(Ok(s1)).await.unwrap();
    assert!(anyl.accept().await.is_ok());
    drop(c1);

    // 第二个连接送入后关闭根来源。
    let (mut c2, s2) = tokio::io::duplex(64);
    tx.send(Ok(s2)).await.unwrap();
    drop(tx); // 来源耗尽 → serve 返回 Ok → 等同 close

    match anyl.accept().await {
        Ok(_) => {} // 赶在关闭前投递成功
        Err(err) => {
            assert!(err.get_ref().unwrap().is::<tokio_cmux::ServerClosed>());
            // 未送达的连接必须被关闭，不得泄漏。
            let mut buf = [0u8; 1];
            let n = tokio::time::timeout(Duration::from_secs(2), c2.read(&mut buf))
                .await
                .expect("must be closed")
                .unwrap();
            assert_eq!(n, 0);
        }
    }
}

/// bench_test.go 派生：并发混合客户端，两类路由各自分流正确。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_mixed_clients() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let httpl = mux.route(Http1Fast::new());
    let rpcl = mux.route(Any);
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);
    spawn_echo4_server(rpcl);

    let mut tasks = Vec::new();
    for _ in 0..16 {
        tasks.push(tokio::spawn(http1_get_ok(addr)));
        tasks.push(tokio::spawn(echo4_roundtrip(addr)));
    }
    for t in tasks {
        t.await.unwrap();
    }
}

/// example_recursive 派生：MuxListener 直接喂 from_incoming，
/// 内层 mux 重嗅探回放的 preface，全程无装箱。
#[tokio::test]
async fn test_recursive_mux() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut outer = CMux::new(listener);
    let h2l = outer.route(Http2::new());
    let outer_any = outer.route(Any);
    tokio::spawn(outer.serve());
    spawn_echo4_server(outer_any);

    let mut inner = CMux::from_incoming(h2l);
    let mut grpcl = inner.route(Http2HeaderFieldPrefix::new("content-type", "application/grpc"));
    let mut other_h2 = inner.route(Any);
    tokio::spawn(inner.serve());

    // (a) grpc 风格 h2 → 内层 grpc 路由。
    let mut ca = TcpStream::connect(addr).await.unwrap();
    ca.write_all(&h2_client_bytes(
        &[("content-type", "application/grpc+proto")],
        END_HEADERS,
    ))
    .await
    .unwrap();
    let mut conn = tokio::time::timeout(Duration::from_secs(5), grpcl.accept())
        .await
        .expect("inner grpc route")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;

    // (b) 其它 h2 → 内层 Any。
    let mut cb = TcpStream::connect(addr).await.unwrap();
    cb.write_all(&h2_client_bytes(&[("content-type", "text/html")], END_HEADERS))
        .await
        .unwrap();
    let mut conn = tokio::time::timeout(Duration::from_secs(5), other_h2.accept())
        .await
        .expect("inner any route")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;

    // (c) 非 h2 → 外层 Any。
    echo4_roundtrip(addr).await;
}
```

- [ ] **Step 2: 运行**

Run: `cargo test --test port_go`
期望：PASS（共 16 个测试）。

- [ ] **Step 3: 全量回归**

Run: `cargo test`
期望：全部 PASS。

- [ ] **Step 4: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add tests/port_go.rs
git commit -m "test: port remaining Go suite (gorpc/error/timeout/close/concurrent/recursive)"
```

### Task 22: tests/tls.rs — TestTLS（真实 rustls 握手）

**Files:**
- Create: `tests/tls.rs`

- [ ] **Step 1: 写测试**

注意：rcgen 0.14 的 `CertifiedKey` 字段名以 docs.rs 为准（0.13 为 `cert`/`key_pair`，0.14 起为 `cert`/`signing_key`）；如编译失败按编译器提示调整字段/方法名，语义不变。

```rust
mod support;

use std::sync::Arc;

use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{Any, CMux, Tls};
use tokio_rustls::rustls;

/// 接受任意服务端证书的测试验证器（自签证书专用）。
#[derive(Debug)]
struct NoVerify;

impl rustls::client::danger::ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// TestTLS：TLS 路由走真实 rustls 握手 + HTTP/1 响应；Any 路由明文。
#[tokio::test]
async fn test_tls_and_plain_share_port() {
    // 自签证书（对应 Go generateTLSCert）。
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_der = ck.cert.der().clone();
    let key_der = rustls::pki_types::PrivateKeyDer::try_from(ck.signing_key.serialize_der())
        .unwrap();
    let server_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let mut tlsl = mux.route(Tls::new());
    let httpl = mux.route(Any);
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);

    // TLS 路由：握手后作 HTTP/1 responder。
    tokio::spawn(async move {
        while let Ok(conn) = tlsl.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(tls_conn) = acceptor.accept(conn).await {
                    serve_http1_conn(tls_conn).await;
                }
            });
        }
    });

    // 明文客户端。
    http1_get_ok(addr).await;

    // TLS 客户端。
    let client_config = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoVerify))
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls = connector.connect(server_name, tcp).await.unwrap();
    tls.write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    let _ = tls.read_to_end(&mut resp).await; // close_notify 缺失容忍
    let s = String::from_utf8_lossy(&resp);
    assert!(s.starts_with("HTTP/1.1 200"), "{s}");
    assert!(s.ends_with("http1"), "{s}");
}
```

- [ ] **Step 2: 运行**

Run: `cargo test --test tls`
期望：PASS（1 个测试）。

- [ ] **Step 3: 提交**

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings
git add tests/tls.rs
git commit -m "test: TLS and plaintext sharing one port via real rustls handshake"
```

---

## Chunk 8: 生态集成、示例与发布

### Task 23: tests/ecosystem.rs — tonic-health + axum 共端口

真实生态验收（spec §1/§8 第 3 层）：tonic Health 服务（替代 Greeter，理由见文档头"落地决策 1"）与 axum 各自经 `MuxListener` 同端口服务，tonic 客户端与 HTTP 客户端各请求一次验证分流。

注意：tonic-health 0.14 的 API 路径（`health_reporter()`、`ServingStatus`、`pb::health_client`）以 docs.rs/tonic-health 0.14 为准；如有出入按编译器提示调整，测试语义不变。

**Files:**
- Create: `tests/ecosystem.rs`

- [ ] **Step 1: 写测试**

```rust
#![cfg(feature = "tonic")]

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{CMux, Http1Fast, Http2HeaderField, MuxConn, MuxListener};

/// 把 MuxListener 适配成 axum 0.8 的 serve::Listener。
/// （accept 契约不允许失败：mux 关闭后挂起，随测试进程结束。）
struct AxumMuxListener {
    inner: MuxListener<TcpStream>,
    local: SocketAddr,
}

impl axum::serve::Listener for AxumMuxListener {
    type Io = MuxConn<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.inner.accept().await {
                Ok(conn) => {
                    let peer = conn.get_ref().peer_addr().unwrap_or(self.local);
                    return (conn, peer);
                }
                Err(_) => std::future::pending::<()>().await,
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local)
    }
}

#[tokio::test]
async fn tonic_and_axum_share_one_port() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    // 注册顺序即优先级：gRPC 在前。tonic/h2 客户端不等服务端 SETTINGS
    // 就发 HEADERS，普通 Http2HeaderField 足够，无需 SendSettings 变体。
    let grpc_l = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let http_l = mux.route(Http1Fast::new());
    let handle = mux.handle();
    tokio::spawn(mux.serve());

    // tonic-health gRPC 服务器（经 MuxListener 的 Stream + Connected impl）。
    let (reporter, health_service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(health_service)
            .serve_with_incoming(grpc_l),
    );

    // axum HTTP 服务器。
    let router = axum::Router::new().route("/", axum::routing::get(|| async { "hello" }));
    let axum_listener = AxumMuxListener { inner: http_l, local: addr };
    tokio::spawn(async move {
        axum::serve(axum_listener, router).await.unwrap();
    });

    // 给两个服务器一点启动时间（accept 循环就绪即可，不依赖精确时序）。
    tokio::time::sleep(Duration::from_millis(100)).await;

    // gRPC 客户端。
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("grpc connect through mux");
    let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
    let resp = client
        .check(tonic_health::pb::HealthCheckRequest { service: String::new() })
        .await
        .expect("health check through mux");
    assert_eq!(
        resp.into_inner().status,
        tonic_health::pb::health_check_response::ServingStatus::Serving as i32
    );

    // HTTP/1 客户端（裸 TCP，不引入额外 HTTP 客户端依赖）。
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    c.read_to_end(&mut resp).await.unwrap();
    let s = String::from_utf8_lossy(&resp);
    assert!(s.starts_with("HTTP/1.1 200"), "{s}");
    assert!(s.ends_with("hello"), "{s}");

    handle.close();
}
```

- [ ] **Step 2: 运行**

Run: `cargo test --features tonic --test ecosystem`
期望：PASS（1 个测试）。同时确认默认 feature 下该文件不参与编译：`cargo test --test ecosystem` 报 0 个测试。

- [ ] **Step 3: 提交**

```bash
cargo fmt && cargo clippy --all-targets --all-features -- -D warnings
git add tests/ecosystem.rs
git commit -m "test: tonic-health + axum sharing one port through the mux"
```

### Task 24: 三个示例（对齐 Go 的 example / example_tls / example_recursive）

**Files:**
- Modify: `examples/grpc_http.rs`（替换 Task 1 占位）
- Create: `examples/tls.rs`
- Create: `examples/recursive.rs`

- [ ] **Step 1: examples/grpc_http.rs**

```rust
//! tonic(gRPC health) 与 axum(HTTP) 共享一个端口。
//!
//! 运行：cargo run --example grpc_http --features tonic
//! 验证：
//!   grpcurl -plaintext 127.0.0.1:23456 grpc.health.v1.Health/Check
//!   curl http://127.0.0.1:23456/

use std::io;
use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{CMux, Http1Fast, Http2HeaderField, MuxConn, MuxListener};

struct AxumMuxListener {
    inner: MuxListener<TcpStream>,
    local: SocketAddr,
}

impl axum::serve::Listener for AxumMuxListener {
    type Io = MuxConn<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.inner.accept().await {
                Ok(conn) => {
                    let peer = conn.get_ref().peer_addr().unwrap_or(self.local);
                    return (conn, peer);
                }
                Err(_) => std::future::pending::<()>().await,
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:23456").await?;
    let addr = listener.local_addr()?;
    let mut mux = CMux::new(listener);

    // 注册顺序即优先级。
    let grpc_l = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let http_l = mux.route(Http1Fast::new());
    tokio::spawn(mux.serve());

    let (reporter, health_service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    let grpc = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(health_service)
            .serve_with_incoming(grpc_l),
    );

    let router = axum::Router::new().route("/", axum::routing::get(|| async { "hello from axum\n" }));
    let http = tokio::spawn(async move {
        axum::serve(AxumMuxListener { inner: http_l, local: addr }, router).await
    });

    println!("serving gRPC health + HTTP on {addr}");
    let _ = tokio::try_join!(grpc, http)?;
    Ok(())
}
```

- [ ] **Step 2: examples/tls.rs**

```rust
//! TLS 与明文 HTTP 共享一个端口（对齐 Go example_tls）。
//!
//! 运行：cargo run --example tls
//! 验证：
//!   curl -k https://127.0.0.1:23457/
//!   curl http://127.0.0.1:23457/

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_cmux::{Any, CMux, Tls};
use tokio_rustls::rustls;

async fn respond_http1<IO: tokio::io::AsyncRead + AsyncWrite + Unpin>(mut conn: IO, body: &str) {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match conn.read(&mut byte).await {
            Ok(0) | Err(_) => return,
            Ok(_) => buf.push(byte[0]),
        }
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let resp = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = conn.write_all(resp.as_bytes()).await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 自签证书（生产环境请换成真实证书）。
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
    let cert_der = ck.cert.der().clone();
    let key_der = rustls::pki_types::PrivateKeyDer::try_from(ck.signing_key.serialize_der())?;
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)?;
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));

    let listener = TcpListener::bind("127.0.0.1:23457").await?;
    let addr = listener.local_addr()?;
    let mut mux = CMux::new(listener);
    let mut tls_l = mux.route(Tls::new());
    let mut plain_l = mux.route(Any);
    tokio::spawn(mux.serve());

    println!("serving TLS + plaintext on {addr}");

    let tls_srv = tokio::spawn(async move {
        while let Ok(conn) = tls_l.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(tls_conn) = acceptor.accept(conn).await {
                    respond_http1(tls_conn, "hello over TLS\n").await;
                }
            });
        }
    });
    let plain_srv = tokio::spawn(async move {
        while let Ok(conn) = plain_l.accept().await {
            tokio::spawn(respond_http1(conn, "hello plaintext\n"));
        }
    });

    let _ = tokio::try_join!(tls_srv, plain_srv)?;
    Ok(())
}
```

- [ ] **Step 3: examples/recursive.rs**

```rust
//! 递归 mux（对齐 Go example_recursive）：外层按协议分流，
//! 匹配出的 HTTP/2 listener 再套一层 mux 按 header 分流——
//! MuxListener 本身就是连接流，可直接喂给 CMux::from_incoming。
//!
//! 运行：cargo run --example recursive
//! 验证（响应是裸文本标签，curl 需允许 HTTP/0.9）：
//!   curl --http0.9 -s http://127.0.0.1:23458/   # → route: not-h2
//! （h2 preface 客户端的两条路由见 tests/port_go.rs::test_recursive_mux）

use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio_cmux::{Any, CMux, Http2, Http2HeaderFieldPrefix, MuxListener};

fn spawn_label_server<IO>(mut l: MuxListener<IO>, label: &'static str)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok(mut conn) = l.accept().await {
            tokio::spawn(async move {
                let _ = conn.write_all(label.as_bytes()).await;
            });
        }
    });
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:23458").await?;
    let addr = listener.local_addr()?;

    let mut outer = CMux::new(listener);
    let h2_l = outer.route(Http2::new());
    let other_l = outer.route(Any);
    tokio::spawn(outer.serve());

    // 内层 mux：在外层匹配出的 HTTP/2 连接上二次分流。
    let mut inner = CMux::from_incoming(h2_l);
    let grpc_l = inner.route(Http2HeaderFieldPrefix::new("content-type", "application/grpc"));
    let h2_other_l = inner.route(Any);
    tokio::spawn(inner.serve());

    spawn_label_server(grpc_l, "route: grpc-over-h2\n");
    spawn_label_server(h2_other_l, "route: other-h2\n");
    spawn_label_server(other_l, "route: not-h2\n");

    println!("recursive mux on {addr}");
    std::future::pending::<()>().await;
    Ok(())
}
```

- [ ] **Step 4: 编译验证**

Run: `cargo check --examples --all-features && cargo check --examples`
期望：两者都通过（后者跳过 grpc_http，因 required-features）。

- [ ] **Step 5: 冒烟运行 recursive 示例**

（macOS 默认没有 GNU `timeout`，用显式后台进程 + kill；curl 需
`--http0.9`，否则拒收裸文本响应。）

```bash
cargo build --example recursive
./target/debug/examples/recursive & PID=$!
sleep 1
curl --http0.9 -s --max-time 2 http://127.0.0.1:23458/
kill $PID
```

期望：curl 输出 `route: not-h2`（GET 不是 h2 preface → 外层 Any）。

- [ ] **Step 6: 提交**

```bash
cargo fmt && cargo clippy --all-targets --all-features -- -D warnings
git add examples
git commit -m "docs: grpc_http, tls and recursive examples"
```

### Task 25: benches/matchers.rs — criterion 留桩

spec §1：criterion 留桩、不设指标门槛。

**Files:**
- Modify: `benches/matchers.rs`（替换占位）

- [ ] **Step 1: 实现**

```rust
//! 基准留桩（spec：首版不设指标门槛）。覆盖两类代表性匹配路径：
//! 纯前缀（Http1Fast）与全状态机（Http2HeaderField）。

use criterion::{criterion_group, criterion_main, Criterion};
use std::hint::black_box;
use tokio_cmux::{Http1Fast, Http2HeaderField, MatchResult, Matcher};

fn h2_wire() -> Vec<u8> {
    // preface + HEADERS(content-type: application/grpc, END_HEADERS)
    let mut frag = vec![0x00, 12];
    frag.extend_from_slice(b"content-type");
    frag.push(16);
    frag.extend_from_slice(b"application/grpc");
    let mut w = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    let len = frag.len();
    w.extend_from_slice(&[(len >> 16) as u8, (len >> 8) as u8, len as u8, 0x1, 0x4, 0, 0, 0, 1]);
    w.extend_from_slice(&frag);
    w
}

fn bench_http1fast(c: &mut Criterion) {
    let req = b"GET /index.html HTTP/1.1\r\nhost: example.com\r\n\r\n";
    c.bench_function("http1fast_advance", |b| {
        b.iter(|| {
            let mut m = Http1Fast::new();
            assert_eq!(m.advance(black_box(req), false), MatchResult::Matched);
        })
    });
}

fn bench_http2_header_field(c: &mut Criterion) {
    let wire = h2_wire();
    c.bench_function("http2_header_field_advance", |b| {
        b.iter(|| {
            let mut m = Http2HeaderField::new("content-type", "application/grpc");
            assert_eq!(m.advance(black_box(&wire), false), MatchResult::Matched);
        })
    });
}

criterion_group!(benches, bench_http1fast, bench_http2_header_field);
criterion_main!(benches);
```

- [ ] **Step 2: 运行**

Run: `cargo bench --bench matchers -- --quick`
期望：两个 bench 跑完并输出耗时（数值不设门槛）。

- [ ] **Step 3: 提交**

```bash
cargo fmt && cargo clippy --all-targets --all-features -- -D warnings
git add benches
git commit -m "chore: criterion bench stubs for matcher hot paths"
```

### Task 26: README、rustdoc 收尾与发布检查

**Files:**
- Create: `README.md`
- Modify: `src/lib.rs`（crate 级文档 + `#![warn(missing_docs)]`）

- [ ] **Step 1: 充实 lib.rs crate 文档并开启 missing_docs**

lib.rs 顶部替换为：

```rust
//! Connection multiplexing for Tokio: sniff the first bytes of each
//! accepted connection (without consuming them) and route it to one of
//! several virtual listeners, so gRPC, HTTP/1, HTTP/2 and TLS servers can
//! share a single port.
//!
//! Port of the Go library [soheilhy/cmux](https://github.com/soheilhy/cmux)
//! (Apache-2.0, same as this crate).
//!
//! # Example
//!
//! ```no_run
//! use tokio::net::TcpListener;
//! use tokio_cmux::{Any, CMux, Http1Fast, Http2HeaderField};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let listener = TcpListener::bind("0.0.0.0:23456").await?;
//! let mut mux = CMux::new(listener);
//!
//! // 注册顺序即优先级。
//! let grpc = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
//! let http = mux.route(Http1Fast::new());
//! let any = mux.route(Any);
//!
//! let handle = mux.handle();
//! tokio::spawn(async move { mux.serve().await });
//!
//! // MuxListener 实现 Stream<Item = io::Result<MuxConn>>：可直接喂给
//! // tonic serve_with_incoming / hyper；axum 经一个小的 serve::Listener
//! // 适配器（见 examples/grpc_http.rs）；也可 accept() 手工消费。
//! # let _ = (grpc, http, any, handle);
//! # Ok(())
//! # }
//! ```
//!
//! # Limitations（与 Go 版相同）
//!
//! - 一条连接只判定一次协议，不支持同连接协议切换。
//! - 匹配按注册顺序，[`Any`] 应放最后。
//! - 默认无嗅探超时：静默客户端会占用匹配任务与 fd，恶意 HTTP/2
//!   CONTINUATION 流可让嗅探缓冲无界增长——生产环境建议设置
//!   [`CMux::sniff_timeout`]。

#![warn(missing_docs)]
```

- [ ] **Step 2: 文档审计（rustdoc 必须覆盖的警告清单，逐条核对）**

| 警告/说明 | 所在 | 已在前面任务写入 |
|---|---|---|
| `advance()` 最大化推进契约 | `Matcher` trait 文档 | Task 3 |
| 上限匹配器禁止 NeedMore | `Matcher` trait 文档 | Task 3 |
| SendSettings 连接污染警告（推荐唯一/最后 HTTP/2 路由） | `Http2HeaderFieldSendSettings` | Task 13 |
| sniff_timeout 生产建议（两类悬挂风险） | `CMux::sniff_timeout` | Task 16 |
| TLS 版本是 record 层 legacy 版本；无 Tls13 变体；收窄拦不住 1.3 | `Tls`/`TlsVersion` | Task 6 |
| Host 可匹配（Go 差异）；缺失 header 恒 Unmatched | `Http1HeaderField` | Task 8 |
| h2 header 名须小写、字节精确比较 | `Http2HeaderField::new` | Task 13 |
| 一次判定/Any 放最后/移植出处 | crate 文档 | 本任务 |

Run: `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features`
期望：无警告（`missing_docs` 若暴露漏写的公开项文档，补齐后重跑）。

- [ ] **Step 3: 写 README.md**

（README 全文如下，用 4 反引号包裹以免内层代码块截断本计划文档；写入
文件的内容是 4 反引号里的部分。README 不参与编译，示意代码里的
`my_grpc_service`/`serve_http_with_axum` 是占位符——完整可运行版本
在 `examples/grpc_http.rs`。）

````markdown
# tokio-cmux

Connection multiplexer for Tokio: sniff the first bytes of each accepted
connection (without consuming them) and route it to one of several virtual
listeners — so gRPC, HTTP/1, HTTP/2 and TLS servers can share one port.

A Rust port of [soheilhy/cmux](https://github.com/soheilhy/cmux) (Go).

## Usage: tonic (gRPC) + axum (HTTP) on one port

```rust
use tokio::net::TcpListener;
use tokio_cmux::{CMux, Http1Fast, Http2HeaderField};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("0.0.0.0:23456").await?;
    let mut mux = CMux::new(listener);

    // Registration order is priority order.
    let grpc_l = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let http_l = mux.route(Http1Fast::new());
    tokio::spawn(async move { mux.serve().await });

    // MuxListener implements Stream<Item = io::Result<MuxConn>>, and with
    // the `tonic` feature MuxConn implements Connected — it plugs straight
    // into tonic's serve_with_incoming:
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(my_grpc_service)
            .serve_with_incoming(grpc_l),
    );

    // Serve http_l with axum through a ~20-line serve::Listener adapter,
    // or consume it manually via http_l.accept().
    serve_http_with_axum(http_l).await
}
```

Sketch only — `my_grpc_service` / `serve_http_with_axum` are placeholders.
Complete runnable programs live in `examples/`:

- `examples/grpc_http.rs` — tonic health service + axum on one port
- `examples/tls.rs` — TLS and plaintext on one port
- `examples/recursive.rs` — a mux inside a mux

## Built-in matchers

| Matcher | Matches |
|---|---|
| `Any` | any connection (register last, as the fallback) |
| `Prefix` | arbitrary byte prefixes (patricia tree) |
| `Http1Fast` | HTTP method-name prefix (fast, optimistic) |
| `Http1` | a full HTTP/1 request line |
| `Http1HeaderField(Prefix)` | exact/prefix match on an HTTP/1 header |
| `Tls` | TLS handshake records (record-layer version) |
| `Http2` | the HTTP/2 client preface |
| `Http2HeaderField(Prefix)` | exact/prefix match on the first HTTP/2 header block |
| `...SendSettings` variants | same, but write the server SETTINGS back first (needed by Java gRPC clients — mind the connection-pollution warning in the rustdoc) |

## Limitations

- The protocol of a connection is decided once; protocol switching on an
  established connection is not supported.
- No sniff timeout by default (matching Go). Set `sniff_timeout` in
  production.

## Features

- `tonic`: implements `tonic::transport::server::Connected` for `MuxConn`.

## License

Apache-2.0. Ported from [soheilhy/cmux](https://github.com/soheilhy/cmux),
Copyright 2016 The CMux Authors.
````

- [ ] **Step 4: 全量验证（对应 CI 矩阵）**

依次运行，全部必须通过：

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo test --features tonic
cargo check --benches --examples --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
```

- [ ] **Step 5: 提交**

```bash
git add README.md src/lib.rs
git commit -m "docs: README, crate docs and missing_docs gate"
```

- [ ] **Step 6: 发布演练（必须在提交之后——dirty 工作树会让 dry-run 直接失败）**

Run: `cargo publish --dry-run`
期望：打包成功（警告可接受，error 不可）。

---

## 最终验收清单（对照 spec §1 已确认的约束）

- [ ] `cargo test` 与 `cargo test --features tonic` 全绿（含移植的 Go 用例全表、新增 END_HEADERS 兜底用例、tonic+axum 生态测试）。
- [ ] 全部内置匹配器齐备：Any / Prefix / Http1Fast / Http1 / Http1HeaderField(Prefix) / Tls / Http2 / Http2HeaderField(Prefix) / SendSettings 两变体。
- [ ] `MuxListener` 可直接喂 tonic `serve_with_incoming`（生态测试证明）。
- [ ] 递归 mux 可用（`test_recursive_mux` + recursive 示例）。
- [ ] LICENSE 为 Apache-2.0 且 README 注明移植来源。
- [ ] CI workflow 覆盖 fmt / clippy / test 双 feature / benches+examples 编译。
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features` 干净（§9 文档要求）。
- [ ] `cargo bench --bench matchers -- --quick` 可运行（§1：criterion 留桩，无指标门槛）。
- [ ] `cargo publish --dry-run` 通过（真正发布到 crates.io 由人工决定，不在本计划内）。

