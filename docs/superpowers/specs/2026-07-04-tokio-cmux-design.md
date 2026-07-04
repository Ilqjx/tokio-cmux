# tokio-cmux 设计文档

日期：2026-07-04
状态：已批准（待实现）
移植来源：[soheilhy/cmux](https://github.com/soheilhy/cmux)（Go，本地副本 `~/taosdata/project/go/src/cmux`）

## 1. 目标与范围

用 Rust 重写 Go 库 cmux：一个连接多路复用器，在同一个 TCP 监听端口上，通过嗅探每个连接的首批字节（不消费数据），把连接按注册顺序路由到不同的虚拟 listener，从而让 gRPC、HTTP/1、HTTP/2、TLS 等协议服务器共用一个端口。

已确认的约束：

- **定位**：通用开源 crate，发布到 crates.io，名为 **`tokio-cmux`**，Apache-2.0 许可（沿袭上游）。
- **运行时**：Tokio 专用，不做运行时抽象。
- **能力**：完整对齐 Go 版全部内置匹配器，包括 HTTP/2 header 匹配和回写 SETTINGS 帧的变体（Java gRPC 客户端兼容性的关键）。
- **仓库**：独立仓库 `~/taosdata/project/rust/cmux`。
- **验收**：移植 Go 版全部测试用例，外加一个 tonic(gRPC) + axum(HTTP) 共端口的真实集成测试。

不在范围内（YAGNI）：

- 运行时无关抽象（futures-io/smol 适配）。
- HPACK 编码器（只需要解码；回写的 SETTINGS 帧是固定字节）。
- 首版性能基准指标（criterion 留桩，不设指标门槛）。

## 2. 架构总览

**Sans-IO 匹配内核 + Tokio 外壳。**

Go 版的匹配器签名是 `func(io.Reader) bool`：匹配器阻塞式地从一个 tee/replay 缓冲区读字节，靠廉价 goroutine 支撑。Rust async 中直接翻译这个模型需要 `Box<dyn Fn -> BoxFuture>` 风格的 async trait 对象，签名复杂、每次匹配堆分配、用户自定义匹配器门槛高，且 tee/replay 缓冲区在 async 借用体系下极易出 subtle bug。

因此本设计改为：**匹配器是同步状态机，不接触 socket**。mux 负责增量地从 socket 读字节进累积缓冲区，把 `&[u8]` 喂给匹配器；匹配器返回三态结果；需要中途回写（HTTP/2 SETTINGS 握手）的场景通过结果携带 `emit` 字节由 mux 代写。匹配结束后，累积缓冲区与底层 IO 一起打包成 `MuxConn`（先回放缓冲、再透传底层），经 mpsc channel 投递给对应的虚拟 `MuxListener`。

数据流：

```
TcpListener::accept
      │  每连接 spawn 一个 tokio task
      ▼
 匹配循环（按路由注册顺序，严格优先级）
   读 socket → 追加累积缓冲 → matcher.advance(&buf, eof)
   NeedMore{emit} → 回写 emit（若有）→ 继续读
   Matched      → MuxConn{buf, io} ── mpsc ──▶ MuxListener::accept()
   Unmatched    → 下一个匹配器（同一份累积缓冲，从头判定）
 全部未命中 → 关闭连接，on_error(NotMatched)
```

### crate 布局

```
src/lib.rs         — 公开 API 出口 + crate 级文档
src/mux.rs         — CMux 主体：builder、accept 循环、每连接匹配任务
src/listener.rs    — MuxListener：虚拟 listener（impl Stream + accept()）
src/conn.rs        — MuxConn：回放缓冲 + 底层 IO 的连接包装
src/matcher.rs     — Matcher trait、MatchResult、Or 组合器、闭包 blanket impl
src/matchers/      — 内置匹配器：any / prefix(patricia) / http1 / tls / http2
src/http2/         — 内部模块（不公开）：HTTP/2 帧读取器 + 只解码的 HPACK
src/error.rs       — CmuxError
tests/             — 移植 Go 集成测试 + tonic/axum 生态集成测试
examples/          — grpc_http.rs、tls.rs、recursive.rs（对齐 Go 三个示例）
```

### 泛型设计

`CMux<IO>` 对底层连接类型泛型（`IO: AsyncRead + AsyncWrite + Unpin + Send + 'static`）：

- `CMux::new(TcpListener)` —— 最常用入口；
- `CMux::from_incoming(impl Stream<Item = io::Result<IO>>)` —— 通用入口。

`MuxListener<IO>` 自身就是 `Stream<Item = io::Result<MuxConn<IO>>>`，因此 Go 版的"递归 cmux"示例（在匹配出的 listener 上再套一层 cmux）自然成立，全程无装箱。

## 3. 公共 API

```rust
let listener = TcpListener::bind("0.0.0.0:23456").await?;
let mut mux = CMux::new(listener);

// 注册顺序即优先级，对齐 Go 语义
let grpc_l = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
let http_l = mux.route(Http1Fast::new());
let any_l  = mux.route(Any);

let handle = mux.handle();               // 对应 Go 的 m.Close()
tokio::spawn(async move { mux.serve().await });

// MuxListener 实现 Stream<Item = io::Result<MuxConn>>，
// 可直接喂给 tonic serve_with_incoming / hyper / axum::serve
Server::builder().add_service(greeter).serve_with_incoming(grpc_l).await?;
```

与 Go API 的对应关系：

| Go | Rust | 说明 |
|---|---|---|
| `cmux.New(l)` | `CMux::new(l)` / `CMux::from_incoming(s)` | |
| `m.Match(...Matcher)` | `mux.route(matcher)` | 多 matcher 的 OR 用 `m1.or(m2)` 组合器 |
| `m.MatchWithWriters(...)` | 同 `route` | 回写能力内建于统一 Matcher trait |
| `m.Serve()` | `mux.serve().await` | 消费 `self` |
| `m.Close()` | `handle.close()` | `handle = mux.handle()` 提前获取 |
| `m.SetReadTimeout(d)` | builder `.sniff_timeout(Duration)` | |
| `m.HandleError(h)` | builder `.on_error(FnMut(CmuxError) -> bool)` | |
| （chan 容量 1024） | builder `.channel_capacity(n)` | 默认 1024 |

## 4. 匹配引擎

### Matcher trait（sans-io 核心）

```rust
pub enum MatchResult {
    Matched,                             // 命中，连接投递给本路由
    Unmatched,                           // 未命中，轮到下一个匹配器
    NeedMore { emit: Option<Bytes> },    // 数据不够；emit 是要先回写给客户端的字节
}

pub trait Matcher: Send + 'static {
    /// data 是到目前为止嗅探到的全部字节（累积，不是增量）；
    /// eof=true 表示不会再有更多数据（对端关闭或嗅探超时）。
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult;
}
```

- **每连接实例化**：`route` 要求 `M: Matcher + Clone`，注册的是"原型"，每个新连接克隆出私有实例。匹配器可放心持有跨调用状态（HTTP/2 帧解析进度、"SETTINGS 已发送"标记），`&mut self`、无锁。
- **闭包便利**：`impl<F: FnMut(&[u8], bool) -> MatchResult + Clone + Send + 'static> Matcher for F`。
- **组合器**：`MatcherExt::or(self, other)` 表达 Go `Match(m1, m2, ...)` 的 OR 语义（依次尝试，任一 Matched 即命中）。

### 每连接匹配循环

一个 tokio task，严格保持 Go 的优先级语义——排前面的匹配器有权"读走"它需要的任意多字节并率先判定，后面的匹配器在同一份累积缓冲上从头开始：

```
对每个路由（按注册顺序）:
    loop {
        match matcher.advance(&buf, eof) {
            Matched => { MuxConn{buf, io} 经 channel 投递；task 结束 }
            Unmatched => break,           // 换下一个路由
            NeedMore { emit } => {
                若有 emit → 写给客户端（写失败 = Sniff 错误，关连接）；
                若已 eof  → 视为 Unmatched；
                否则从 socket 读一段追加进 buf（受嗅探期限约束）
            }
        }
    }
全部路由未命中 → 关闭连接，on_error(NotMatched)
```

单次读的 chunk 大小 1024 字节起、按需增长；HTTP/1 类匹配器自身限制 4096 字节上限（对齐 Go `maxHTTPRead`）。

### 超时与 EOF

`.sniff_timeout(d)` 是**整个匹配阶段的绝对期限**（对齐 Go 在匹配开始前 `SetReadDeadline` 一次的行为）。期限到达或对端关闭后不再读 socket，此后每个尚未判定的匹配器以 `eof=true` 被调用一次，只能基于已有字节判定——能判则判（如 patricia 前缀已完整命中），不能判即 Unmatched。匹配成功后期限解除，不影响交给协议服务器的连接。

### 背压

每个 `MuxListener` 内部是 `tokio::sync::mpsc::channel(1024)`（容量经 builder 可调，对齐 Go `bufLen`）。某协议服务器消费慢时，该路由的 `send().await` 挂起，只阻塞这一条连接的 task；accept 主循环与其它连接不受影响——与 Go 行为一致。

### 关闭

`handle.close()` 触发内部 `CancellationToken`：

1. serve 的 accept 循环停止；
2. 正在匹配/投递中的连接直接关闭；
3. 每个 `MuxListener::accept()` 返回 `Err(ServerClosed)`（作为 Stream 则终止）；
4. channel 中排队未取走的连接被逐一关闭（对齐 Go 的 drain 逻辑）；
5. `serve()` 返回 `Ok(())`。

重复 close 幂等。`CMux` 被 drop 前未调用 close 时行为等同 close（Drop guard）。

### 错误处理

```rust
pub enum CmuxError {
    Accept(io::Error),                  // accept 失败
    NotMatched { peer_addr: Option<SocketAddr> },
    Sniff(io::Error),                   // 匹配阶段读/写失败（仅涉事连接）
}
```

`on_error(FnMut(CmuxError) -> bool)`：返回 `false` 令 `serve()` 退出并返回该错误。默认策略对齐 Go：`NotMatched` 与单连接 `Sniff` 错误继续服务；`Accept` 遇到瞬时错误（`WouldBlock` / `ConnectionAborted` 等）继续，不可恢复错误退出。

## 5. 内置匹配器

| Rust | 对应 Go | 实现要点 |
|---|---|---|
| `Any` | `Any()` | 无条件 `Matched` |
| `Prefix::new([...])` | `PrefixMatcher` | 移植 patricia 树；字节不够且未判定 → `NeedMore` |
| `Http1Fast::new()` | `HTTP1Fast()` | 8 个 HTTP 方法名的 `Prefix` 特例，可加自定义方法 |
| `Tls::new()` / `Tls::versions([...])` | `TLS()` | 3 字节前缀 `0x16, major, minor`，默认 SSL3.0–TLS1.2；TLS1.3 ClientHello 的 record 版本号是 0x0301/0x0303，天然覆盖 |
| `Http1` | `HTTP1()` | `httparse` 解析请求行，上限 4096 字节 |
| `Http1HeaderField` / `Http1HeaderFieldPrefix` | 同名 | `httparse` 解析完整请求头后比对（精确 / 前缀） |
| `Http2` | `HTTP2()` | 24 字节 client preface 前缀比对 |
| `Http2HeaderField` / `Http2HeaderFieldPrefix` | 同名 | preface → 逐帧解析 → HPACK 解码 HEADERS/CONTINUATION → 找到目标 header 即判定 |
| `Http2HeaderFieldSendSettings` / `...PrefixSendSettings` | `HTTP2MatchHeaderFieldSendSettings` 等 | 同上，但收到客户端 SETTINGS 帧后经 `NeedMore { emit }` 回写服务端 SETTINGS（Java gRPC 客户端在收到服务端 SETTINGS 前不会发 HEADERS）；"已发送"标记存在匹配器实例中；对客户端的 SETTINGS ACK 帧不重复回写（对齐 Go） |

### 内部 HTTP/2 支持（`src/http2/`，不公开）

- **帧读取器**（约 150 行）：9 字节帧头 + SETTINGS / HEADERS / CONTINUATION 三种帧型即可，其余帧型跳过负载。
- **HPACK 解码器**（约 500 行）：静态表 61 项 + 动态表 + Huffman 解码表，**只解码不编码**。选择手写而非依赖 `hpack`（2015 年后无维护）或 `fluke-hpack`（小众 fork）：这段逻辑是本 crate 的核心价值，自持最稳妥。用 Go `x/net/http2/hpack` 的测试向量验证正确性。

## 6. MuxConn

```rust
pub struct MuxConn<IO> { replay: Bytes, io: IO }
```

- `AsyncRead`：先吐尽嗅探缓冲（replay），再透传底层 IO；
- `AsyncWrite`：直接透传；
- `get_ref()` / `get_mut()` / `into_parts() -> (Bytes, IO)`：Go 版"TLS 类型断言失败导致 `http.Request.TLS` 缺失"的痛点，在 Rust 里用 `into_parts` 显式解包解决；
- feature `tonic`（默认关闭）：为 `MuxConn` 实现 `tonic::transport::server::Connected`（`serve_with_incoming` 的 bound 必需），当 `IO: Connected` 时转发 `connect_info`。

## 7. 依赖

运行时依赖（刻意最小）：

- `tokio`（features: net, io-util, sync, rt）
- `bytes`
- `httparse`
- `tokio-util`（CancellationToken）
- `futures-core`（Stream trait）
- 可选：`tonic`（feature `tonic`，仅 Connected impl）

dev-dependencies：`tonic` + `prost`、`axum`、`tokio-rustls` + `rcgen`（TLS 示例）、`criterion`（基准留桩）。

## 8. 测试策略

三层：

1. **纯单测（无网络）**——sans-io 的红利：
   - patricia 树（移植 `patricia_test.go`）；
   - HTTP/2 帧解析、HPACK 解码（Go `x/net/hpack` 测试向量）；
   - 每个匹配器直接喂 `&[u8]` 断言三态结果，覆盖"字节一个一个到达"的增量路径与 eof 截断路径。
2. **移植 Go 集成测试**（`cmux_test.go` 全部用例，tokio 本地 TCP 重写）：
   Read / Any / TLS / HTTP2 / HTTP2HeaderField（含不匹配、Prefix 变体）/ SendSettings / HTTP1Fast 优先级顺序 / 超时 / ErrorHandler / Close（含排队连接 drain）/ 并发多连接 / 递归 mux。
3. **真实生态集成测试**：tonic Greeter + axum 各自经 `MuxListener` 同端口服务，用 tonic 客户端与 HTTP 客户端各请求一次验证分流正确。

CI：GitHub Actions —— `cargo fmt --check`、`cargo clippy -D warnings`、`cargo test`（含 feature 矩阵：默认 / `tonic`）。

## 9. 文档与发布

- README 与 rustdoc 对照 Go 版写法，首页给出 tonic + axum 共端口示例；
- 注明移植来源 `soheilhy/cmux` 与 Apache-2.0 许可；
- 记录 Go 版同款限制：一条连接只判定一次协议（不支持同连接协议切换）；匹配按注册顺序，`Any` 应放最后。
