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

**advance() 的推进契约（规范性要求）**：`advance()` 必须对传入的缓冲区做**最大化推进**——`NeedMore` 严格表示"以当前字节无法判定"。这是硬性契约而非建议：mux 收到 `NeedMore` 后会阻塞等待 socket 上的新字节，若匹配器在缓冲区已可判定时仍返回 `NeedMore`（例如客户端一次性发完 preface+SETTINGS+HEADERS 后等待响应，而匹配器停在 SETTINGS 处返回 `NeedMore { emit }`），且未设嗅探超时（默认无超时），连接将永久挂起。由此有一个与 Go 的**有意的良性差异**：若同一次 `advance` 调用内已能判定 Matched/Unmatched，则跳过 SETTINGS 回写（Go 对非 ACK 的客户端 SETTINGS 帧一律回写、对 ACK 跳过——见 §5）；回写只在"确实还需要等客户端发更多数据"时才有意义。

- **每连接实例化**：`route` 要求 `M: Matcher + Clone`，注册的是"原型"，每个新连接克隆出私有实例。匹配器可放心持有跨调用状态（HTTP/2 帧解析进度、"SETTINGS 已发送"标记），`&mut self`、无锁。
- **闭包便利**：`impl<F: FnMut(&[u8], bool) -> MatchResult + Clone + Send + 'static> Matcher for F`。
- **组合器**：`MatcherExt::or(self, other)` 表达 Go `Match(m1, m2, ...)` 的 OR 语义。语义精确定义：先把 `m1` 驱动到 Matched/Unmatched 终态（期间 `m1` 的 `NeedMore`/`emit` 原样向外传递），`m1` Unmatched 后才开始咨询 `m2`——与 Go 逐个跑完再换下一个的顺序一致，保证优先级语义不变。

### 每连接匹配循环

一个 tokio task，严格保持 Go 的优先级语义——排前面的匹配器有权"读走"它需要的任意多字节并率先判定，后面的匹配器在同一份累积缓冲上从头开始：

```
对每个路由（按注册顺序）:
    loop {
        match matcher.advance(&buf, eof) {
            Matched => { MuxConn{buf, io} 经 channel 投递；task 结束 }
            Unmatched => break,           // 换下一个路由
            NeedMore { emit } => {
                若已 eof  → 丢弃 emit、视为 Unmatched
                            （顺序敏感：eof 后回写既无意义又白白污染连接，见 §5 污染警告）；
                否则先写 emit（若有；写失败 = Sniff 错误，关连接），
                再从 socket 读一段追加进 buf（受嗅探期限约束）
            }
        }
    }
全部路由未命中 → 关闭连接，on_error(NotMatched)
```

单次读的 chunk 大小 1024 字节起、按需增长。设有字节上限的匹配器（见 §5 各行），**到达自身上限仍无法判定时必须返回 Unmatched，禁止返回 NeedMore**（规范性要求：此处返回 NeedMore 在默认无超时下永久挂起；不作规定则两种实现都"合规"，一种挂起、一种静默错误路由）。

### 超时与 EOF

`.sniff_timeout(d)` 是**整个匹配阶段的绝对期限**（对齐 Go 在匹配开始前 `SetReadDeadline` 一次的行为）。**默认无超时**（`None`，对齐 Go 的 `noTimeout` 默认值）——因此上文 `advance()` 的最大化推进契约是防"数据已可判定却继续等"这类挂起的唯一保障，实现与文档都必须强调它。注意最大化推进契约管不住另一类悬挂：客户端建连后一字节不发，匹配 task 与 fd 将被无限期占用；同理，HTTP/2 header 匹配器无字节上限，客户端持续发送不带 `END_HEADERS` 的 CONTINUATION 帧可让嗅探缓冲无界增长——两者都与 Go 行为完全相同（继承的风险，非本设计新增），保留 `None` 默认是为对齐；rustdoc 须以这两个风险为由建议生产环境显式设置 `sniff_timeout`。期限到达或对端关闭后不再读 socket，此后每个尚未判定的匹配器以 `eof=true` 被调用一次，只能基于已有字节判定——能判则判（如 patricia 前缀已完整命中），不能判即 Unmatched。匹配成功后期限解除，不影响交给协议服务器的连接。

### 背压

每个 `MuxListener` 内部是 `tokio::sync::mpsc::channel(1024)`（容量经 builder 可调，对齐 Go `bufLen`）。某协议服务器消费慢时，该路由的 `send().await` 挂起，只阻塞这一条连接的 task；accept 主循环与其它连接不受影响——与 Go 行为一致。

### 关闭

`handle.close()` 触发内部 `CancellationToken`：

1. serve 的 accept 循环停止；
2. 正在匹配/投递中的连接经 CancellationToken 立即中止并关闭；
3. 每个 `MuxListener::accept()` 返回 `Err(io::Error)`，`ErrorKind::Other`、内部错误类型为 `ServerClosed`（可 downcast 识别；作为 Stream 则终止）；
4. channel 中排队未取走的连接被逐一关闭（对齐 Go 的 drain 逻辑）；
5. `serve()` 返回 `Ok(())`。

重复 close 幂等。`CMux` 被 drop 前未调用 close 时行为等同 close（Drop guard）。

与 Go 的三处有意差异：Go 区分 `ErrListenerClosed`（connc 被关）与 `ErrServerClosed`（donec 被关），本设计合并为单一 `ServerClosed`——两者对调用方的含义相同（listener 不会再产出连接）；Go 的 `Close()` 只关 donec、依赖调用方自行关闭根 listener，本设计的 `close()` 直接停止 accept 循环并释放根 listener，语义更完整；Go 对在途匹配是"跑完再丢弃"（close 只关 donec，匹配 goroutine 到投递 select 时才发现关闭），本设计立即取消——tokio 下取消更干净，且 close 不会被慢客户端的在途匹配拖住。

### 错误处理

```rust
pub enum CmuxError {
    Accept(io::Error),                  // accept 失败
    NotMatched { peer_addr: Option<SocketAddr> },
    Sniff(io::Error),                   // 匹配阶段读/写失败（仅涉事连接）
}
```

**调用模型**：错误事件统一经一条内部 mpsc 汇聚到 serve 循环，handler 只在 serve 循环里单线程调用。这不是实现细节而是设计约束：`NotMatched`/`Sniff` 产生在各连接独立的 task 里、`Accept` 产生在 accept 循环里，裸 `FnMut` 无法被并发调用（若在产生点直接调用，则需要 `Sync` bound + 锁），且"handler 返回 false → serve() 退出"需要回传通道——汇聚模型让两个问题同时消失。代价是判定在途的短暂窗口内 accept 循环照常运转，可接受。

`on_error(FnMut(CmuxError) -> bool)`：返回 `false` 一律令 `serve()` 退出并返回该错误。**有意差异**：Go 中 handler 对 `NotMatched` 返回 false 只是关闭根 listener，`Serve()` 返回的是随后 Accept 的失败而非 `ErrNotMatched`；本设计直接返回触发退出的那个错误，信息更完整。返回 `true` 时对齐 Go 的两段式判定（Go `handleErr` 中 handler 返回 true 后仍要过 `net.Error.Temporary()` 这一关）：`NotMatched` 与单连接 `Sniff` 错误继续服务；`Accept` 错误只有瞬时类才继续，不可恢复错误即使 handler 返回 true 也退出。

**瞬时类判定不能只看 `io::ErrorKind`**：ErrorKind 白名单为 `WouldBlock` / `TimedOut` / `ConnectionAborted` / `ConnectionReset` / `Interrupted`，但 Go 的 `Temporary()` 明确包含 **EMFILE/ENFILE**（fd 耗尽——最经典的必须挺过去的 accept 错误），而这两个 errno 映射不到任何 `io::ErrorKind`，必须经 `raw_os_error()` 对照 `libc::EMFILE` / `libc::ENFILE` 补齐（cfg(unix)；Windows 上对应 `WSAEMFILE`）。缺了这一条，fd 耗尽时本设计退出而 Go 继续服务，是行为回退。默认 handler 恒返回 true。

## 5. 内置匹配器

| Rust | 对应 Go | 实现要点 |
|---|---|---|
| `Any` | `Any()` | 无条件 `Matched` |
| `Prefix::new([...])` | `PrefixMatcher` | 移植 patricia 树；字节不够且未判定 → `NeedMore` |
| `Http1Fast::new()` | `HTTP1Fast()` | 8 个 HTTP 方法名的 `Prefix` 特例，可加自定义方法 |
| `Tls::new()` / `Tls::versions([...])` | `TLS()` | 3 字节前缀 `0x16, major, minor`，默认 SSL3.0–TLS1.2。**版本号是 record 层的 legacy 版本而非协商版本**：TLS1.3 ClientHello 的 record 版本恒为 0x0301/0x0303（RFC 8446），默认集因此天然覆盖 1.3；同理，版本枚举**不提供 Tls13 变体**（0x0304 匹配不到任何真实握手，提供即全量中断），且 rustdoc 必须警告 `versions([Tls12])` 之类的收窄**拦不住** TLS1.3 客户端 |
| `Http1` | `HTTP1()` | `httparse` 解析请求行，上限 4096 字节（Go `maxHTTPRead`——注意 Go 中该上限**仅**作用于 `HTTP1()`，勿套到别的匹配器）；到达上限未判定 → Unmatched（对齐 Go：LimitedReader 截断令 ReadLine 失败返回 false） |
| `Http1HeaderField` / `Http1HeaderFieldPrefix` | 同名 | `httparse` 解析完整请求头后比对（精确 / 前缀）。值比较对齐 Go `Header.Get` 语义：**只取重复 header 的第一个值**、值做 OWS 修剪、header 名 ASCII 不区分大小写（`httparse` 返回原始名字，Go 会规范化）。上限 1 MiB（**有意的安全界**——Go 走 `http.ReadRequest` 实际无显式上限），到达上限未判定 → Unmatched。**有意差异**：Go 的 `ReadRequest` 把 Host 提升为 `req.Host` 并从 Header 中删除，导致 `HTTP1HeaderField("Host", …)` 在 Go 中永不命中；这是实现事故而非设计意图，本设计把 Host 当普通 header 对待，rustdoc 标注此差异 |
| `Http2` | `HTTP2()` | 24 字节 client preface 前缀比对 |
| `Http2HeaderField` / `Http2HeaderFieldPrefix` | 同名 | preface → 逐帧解析 → HPACK 解码 HEADERS/CONTINUATION，判定条件见下 |
| `Http2HeaderFieldSendSettings` / `...PrefixSendSettings` | `HTTP2MatchHeaderFieldSendSettings` 等 | 同上，但收到客户端 SETTINGS 帧且缓冲区尚不足以判定时，经 `NeedMore { emit }` 回写服务端 SETTINGS（Java gRPC 客户端在收到服务端 SETTINGS 前不会发 HEADERS）；"已发送"标记存在匹配器实例中；对客户端的 SETTINGS ACK 帧不重复回写（对齐 Go） |

**HTTP/2 header 匹配器的完整判定条件**（对齐 Go `matchHTTP2Field`）：

- **判定粒度是帧片段而非单个 header 字段**：HPACK 以 HEADERS/CONTINUATION 的 HeaderBlockFragment 为单位**完整解码**；一个片段解码完毕后，若目标 header 名在至今解码的字段中出现过，立即进入终态——**任一出现的值满足比较条件即 Matched（sticky-OR），全部出现均不满足才 Unmatched**。同一片段内目标 header 重复出现时（如 `x-tenant: staging` 后跟 `x-tenant: prod`），"遇到第一个不匹配值立即 Unmatched"的实现与 Go 路由结果相反，禁止采用。
- **Unmatched** 的其余终止条件：
  1. 首个 header 块结束（`END_HEADERS` 标志）仍未出现目标 header 名——缺此条件，任何不含目标 header 的 HTTP/2 连接都会让匹配器永远 `NeedMore`，饿死后续低优先级路由；
  2. preface 不符、帧序非法（见下方帧读取器）、帧解析错误或 HPACK 解码错误。

**测试覆盖注记**：移植测试 `TestHTTP2MatchHeaderField` 把值不匹配的变体注册在命中变体之前，走的是**值不匹配**路径；"END_HEADERS 仍未出现目标名"这一条在 Go 测试套件中**没有覆盖**，§8 必须新增专门测试。

**SendSettings 的连接污染警告（必须写进 rustdoc）**：SendSettings 变体可能先回写服务端 SETTINGS、随后因值不匹配返回 Unmatched——连接落到下一个路由时，线上已存在下游 handler 从未发出的字节（客户端还会 ACK 这个 SETTINGS，tonic/h2 收到自己未发过的 SETTINGS 的 ACK 会按协议错误终止连接）。Go 有同样隐患并以 "Prefer Matchers over MatchWriters" 警告；本设计把回写并入统一 trait，必须给出等价警告：优先用 `Http2HeaderField`，仅为兼容 Java gRPC 客户端才用 SendSettings 变体，且建议将其作为唯一（或最后一个）HTTP/2 类路由。

### 内部 HTTP/2 支持（`src/http2/`，不公开）

- **帧读取器**（约 150 行）：9 字节帧头 + SETTINGS / HEADERS / CONTINUATION 三种帧型，其余帧型**仅在 header 块之外**允许并跳过负载。**帧序校验（对齐 Go `Framer.checkFrameOrder`，规范性要求）**：HEADERS 无 `END_HEADERS` 之后、`END_HEADERS` 到来之前，只允许同一 stream 的 CONTINUATION 帧，出现任何其它帧即帧序错误 → Unmatched；无前导 HEADERS 的 CONTINUATION 同理。缺此校验会把 Go 判为非法的字节流判成 Matched——同样的字节路由结果与 Go 相反，且构造性客户端可借此绕过匹配器优先级。
- **HPACK 解码器**（约 500 行）：静态表 61 项 + 动态表（初始大小 4 KiB，对齐 Go `hpack.NewDecoder(4<<10, ...)`）+ Huffman 解码表，**只解码不编码**。选择手写而非依赖 `hpack`（2015 年后无维护）或 `fluke-hpack`（小众 fork）：这段逻辑是本 crate 的核心价值，自持最稳妥。用 Go `x/net/http2/hpack` 的测试向量验证正确性。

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

- `tokio`（features: net, io-util, sync, rt, time——`sniff_timeout` 需要 time）
- `bytes`
- `httparse`
- `tokio-util`（CancellationToken）
- `futures-core`（Stream trait）
- `libc`（cfg(unix)，仅取 `EMFILE`/`ENFILE` 常量用于瞬时错误判定；Windows 用 `WSAEMFILE` 常量值）
- 可选：`tonic`（feature `tonic`，仅 Connected impl）

dev-dependencies：`tonic` + `prost`、`axum`、`tokio-rustls` + `rcgen`（TLS 示例）、`criterion`（基准留桩）。

## 8. 测试策略

三层：

1. **纯单测（无网络）**——sans-io 的红利：
   - patricia 树（移植 `patricia_test.go`）；
   - HTTP/2 帧解析、HPACK 解码（Go `x/net/hpack` 测试向量）；
   - 每个匹配器直接喂 `&[u8]` 断言三态结果，覆盖"字节一个一个到达"的增量路径与 eof 截断路径。
2. **移植 Go 集成测试**（`cmux_test.go` 全部用例，tokio 本地 TCP 重写）：
   Read / Any / TLS / HTTP2 / HTTP2HeaderField（含不匹配、Prefix 变体）/ SendSettings / HTTP1Fast 优先级顺序 / 超时 / ErrorHandler / Close（含排队连接 drain）/ ListenerClose / HTTPGoRPC / 并发多连接 / 递归 mux。两个用例需特别点名，因为它们映射到 `or()` 组合器而非直接移植：`TestMultipleMatchers` 是唯一覆盖 Go `Match(m1, m2, m3)` OR 分组语义的用例；`TestHTTPGoRPC`（`Match(HTTP2(), HTTP1Fast())` + `Any` 兜底裸 RPC）是唯一让 OR 组第一个匹配器先经 NeedMore 消费嗅探字节、失败后才轮到**第二个**匹配器命中的用例——恰是 `or()` 的 NeedMore 传递最易出错的路径，漏掉它意味着错误的 `or()` 实现能通过整个套件。
   **新增（Go 套件没有的）用例**：HTTP/2 连接的首个 header 块不含目标 header 名时，匹配器须在 `END_HEADERS` 处及时 Unmatched 并落到下一路由（§5 判定条件 1 目前无任何覆盖）。
3. **真实生态集成测试**：tonic Greeter + axum 各自经 `MuxListener` 同端口服务，用 tonic 客户端与 HTTP 客户端各请求一次验证分流正确。

CI：GitHub Actions —— `cargo fmt --check`、`cargo clippy -D warnings`、`cargo test`（含 feature 矩阵：默认 / `tonic`）。

## 9. 文档与发布

- README 与 rustdoc 对照 Go 版写法，首页给出 tonic + axum 共端口示例；
- 注明移植来源 `soheilhy/cmux` 与 Apache-2.0 许可；
- 记录 Go 版同款限制：一条连接只判定一次协议（不支持同连接协议切换）；匹配按注册顺序，`Any` 应放最后。
