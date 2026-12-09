# QUIC 端口隧道重构设计

本文定义新客户端与新服务端的架构和协议。首版交付静态 TCP、UDP 端口映射，启动和重连时注册。客户端到每个配置的服务器维持一条 QUIC 连接，控制消息、各条转发流和 UDP 数据报共用这条加密连接。

## 1. 从访问者的角度看系统

假设客户端发布本地网站和 DNS 服务。下面是客户端的目标配置示例，字段名供新实现使用。

```yaml
server:
  endpoint: tunnel.example.com:7443
  trustedPublicKeyFile: ./server-public.pem
  clientId: office
  credentialFile: ./office.token
mappings:
  - id: website
    protocol: tcp
    remotePort: 18080
    localAddress: 127.0.0.1:8080
  - id: dns
    protocol: udp
    remotePort: 1053
    localAddress: 127.0.0.1:5353
```

服务端在 UDP 7443 接受客户端的 QUIC 会话，核验身份和端口权限，随后分别监听公网 TCP 18080 和 UDP 1053。访客用普通浏览器打开 `http://tunnel.example.com:18080` 即可访问网站，DNS 客户端向 UDP 1053 发包即可访问 DNS 服务。访客只使用原服务的协议。QUIC 加密覆盖两台隧道节点之间的链路；网站需要浏览器端 HTTPS 时，由目标 HTTPS 服务提供证书并处理握手。

| 谁找谁 | 查找依据 | 得到什么 |
| --- | --- | --- |
| 公网监听器找客户端 | 绑定地址、TCP/UDP、公网端口 | 已认证的会话和映射 ID |
| 服务端把响应交回访客 | 当前会话、QUIC streamId | TCP 访客通道，或 UDP 监听器及访客地址 |
| 客户端找到本地服务 | 本地配置中的映射 ID，并校验协议 | 允许连接的本机目标 |
| 客户端在活动流上收发 | 当前会话、QUIC streamId | 对应的 TcpMux 或 UdpMux |

## 2. 分层和依赖

```mermaid
flowchart LR
    V[公网访客] --> L[服务端 TCP 或 UDP 监听器]
    L --> B[端口绑定与访客流]
    B --> Q[服务端 QUIC 会话]
    Q <--> C[客户端 QUIC 会话]
    C --> D[DispatchHandler]
    D --> P[MuxPool]
    P --> M[TcpMux 或 UdpMux]
    M <--> A[本地服务]
```

图中箭头表示入站访问如何找到本地服务，回写沿原绑定返回。建议先按下表划分 Java 包，每个包围绕它拥有的状态组织代码。

| 包 | 核心对象 | 负责的事 |
| --- | --- | --- |
| `core.spi` | Invoker、Filter、FilterProvider | 构造两端的操作责任链，传递上下文和异步结果 |
| `protocol` | ControlMessage、Open、OpenResult、DatagramHeader、Codec | 线格式、序列化、长度和版本校验；只依赖消息值类型 |
| `transport.quic` | NettyClient、NettyServer、QUIC 通道适配器 | QUIC/TLS 建链、建流、数据报、可写事件和半关闭 |
| `client.session` | ClientSession、DispatchHandler | 登录、注册、重连，接收已认证会话的新流和数据报 |
| `client.mux` | MuxPool、TcpMux、UdpMux | 准入、创建本地通道、双向传输和终止 |
| `server.session` | ServerSession、SessionRegistry | 认证后的会话所有权、心跳、会话结束清理 |
| `server.binding` | BindingRegistry、PortBinding | 授权、占用并监听端口，维护监听器到会话的路由 |
| `server.forward` | TcpVisitor、UdpAssociation | 管理访客侧通道、流绑定、回写和流级清理 |
| `bootstrap` | 客户端和服务端启动入口 | 读取配置，装配 SPI、EventLoop、业务线程池和共享时间轮 |

**依赖方向。** 启动层负责装配。会话层调用协议和传输 API，传输层通过已注入的回调上报事件。客户端 MUX 只持有自己的流、本地通道和容量凭证。服务端访客对象只持有自己的绑定和会话引用。两端共享协议与传输契约，各自拥有业务对象，避免一个公共 Session 类长出两套生命周期。

### 两端的 Invoker 怎么用

客户端按服务器资源构造一个 Invoker；服务端按服务端点构造一个 Invoker。启动时通过 Java SPI 的 ServiceLoader 加载过滤器工厂，按配置启用、按显式顺序排序，同序以名称稳定排序，过滤器重名或缺失时报告配置错误。装配一次，连接重建时沿用。典型调用顺序为 `日志 → 限流 → NettyClient / NettyServer`。

Invoker 的输入是操作及上下文，例如客户端 CONNECT、REGISTER 或服务端 LISTEN、BIND；返回异步结果。终端在传输操作中调用 Netty，在 BIND 中委托 BindingRegistry 完成注册事务。Filter 可以拒绝一次操作，或恰好一次调用下游，并在异步结果完成时记录结果。登录凭据、原始载荷不进入日志。认证和会话状态检查由核心处理器强制执行，过滤器的装配顺序不能跳过这些检查。控制操作经过 Invoker，建立好的流由通道处理器直接转发 ByteBuf。

## 3. 建链、登录和端口注册

1. 服务端初始化可持久化的密钥和证书，重启时加载同一身份；客户端从可信渠道取得服务端公钥。NettyClient 使用 QUIC TLS 上下文完成 TLS 1.3 握手，验证证书公钥与本地信任配置相符，双方协商应用协议标识 `port-tunnel/1`。加密上下文贯穿会话。QUIC 负责密钥派生、包加密与完整性校验，业务 codec 负责消息编码。[RFC 9001](https://www.rfc-editor.org/rfc/rfc9001.html)
2. 握手完成后，客户端创建唯一的双向控制流并发送 LOGIN。服务端根据 clientId 校验凭据及发布端口的权限，返回 LOGIN_OK 和此次登录生成的随机 UUID sessionId。每个 clientId 首版允许一个活动会话，重复登录返回 SESSION_BUSY；旧会话失活并清理后新会话可以注册。登录和端口注册仅使用完成握手后的数据。
3. 认证成功后，两端将登录处理器切换到已认证会话处理器。客户端安装 DispatchHandler 并准备好本地映射索引，再发送 REGISTER。控制流继续处理注册、错误和心跳；新数据流通过会话的子流初始化器进入 DispatchHandler。认证前的业务流立即拒绝。
4. REGISTER 一次携带静态映射列表。服务端对整个批次校验端口范围、授权、协议能力和冲突，逐项预留键、创建监听器。所有监听器就绪才提交整批、开放分发并返回 REGISTER_OK。中途失败则关闭本批创建的通道、释放预留、报告失败的映射及原因。预留期间 TCP 暂停接入或拒绝，UDP 丢弃；注册表只向转发层暴露已提交绑定。协议与地址的实际冲突最终以操作系统 bind 结果为准。
5. 控制流和业务流独立排序。服务端提交后首条 OPEN 可以早于 REGISTER_OK 到达客户端。客户端在 REGISTER 发出前已备好处理器，可接受当前批次中合法映射的 OPEN；对运维报告“已就绪”仍须收到 REGISTER_OK。注册超时且结果未知时关闭本会话，走完整重连流程。

首版本地目标留在客户端配置中。线上注册携带映射 ID、传输协议和请求的远端端口，服务端的 OPEN 引用这个 ID。服务端使用自身配置的公网绑定地址、许可端口范围、凭据校验信息及会话配额。固定端口冲突明确报错，确保访客始终能在约定端口找到服务。

## 4. 流标识、协议和序列化

QUIC 为每个新流分配 streamId，同一连接内唯一，流结束后该 ID 在该连接上作废。转发状态以 `(sessionId, streamId)` 标识，单会话内部仅需以 streamId 查表。这个组合也用于跨节点日志关联，避免另行维护全局递增序列。两条访客 TCP 连接即使访问同一个映射，也各自取得新的双向流。[RFC 9000 §2.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-2.1)

| 位置 | 消息或内容 | 字段及处理 |
| --- | --- | --- |
| 控制流 | LOGIN / LOGIN_OK | clientId、凭据 / sessionId 和协商能力 |
| 控制流 | REGISTER / REGISTER_OK | 请求序号、映射列表 / 原序号、已绑定的映射与端口 |
| 控制流 | ERROR、PING / PONG | 原请求序号和错误码，或原样回送的心跳序号 |
| 服务端新建的双向流 | OPEN | 当前原生 streamId、映射 ID、TCP 或 UDP。接收方校验首部 ID 与所在流一致 |
| 同一流的反方向 | OPEN_OK / OPEN_ERR | 就绪确认或错误码，例如 UNKNOWN_MAPPING、CAPACITY、CONNECT_TIMEOUT |
| TCP 流就绪后 | 连续字节 | 由原生流隐含标识与协议。每个方向写 FIN 表达该方向结束，异常用流复位 |
| UDP 会话 | QUIC DATAGRAM | 当前会话内 UDP 关联的 streamId 加一份完整 UDP 载荷；所属双向流维持关联生命周期 |

**编码约定。** 首版控制帧和开流握手帧使用固定头，依次为 magic（2 B）、版本（1 B）、消息类型（1 B）、序列化器 ID（1 B）、消息体长度（4 B，无符号网络字节序）。首版序列化器选 UTF-8 JSON，便于联调，只解码预定义消息类型。首版建议单帧体上限 64 KiB，映射数量另设配置上限。定义消息类型编号、固定 magic 和错误码的唯一位置是共享协议模块；实现第一步冻结编号并保存编码样例。JSON 中的 streamId 使用十进制字符串以保留精度。UDP 数据报头使用固定 8 B 网络字节序 streamId，其余字节均属原始数据报，允许空载荷。

流式解码器处理半帧、粘连及超限长度。TCP 收到成功握手帧后立即切换到原始字节模式，同一次读取中帧尾剩余的业务字节继续交给转发器。非法控制帧终止会话，非法 OPEN 只终止相应流。已知版本内的业务失败通过带原因的结果返回，控制消息不能被解释成待转发的数据。

## 5. TCP 主路径和 MuxPool

```mermaid
sequenceDiagram
    participant V as 浏览器
    participant S as 服务端监听器
    participant D as 客户端 DispatchHandler
    participant M as TcpMux
    participant A as 本地 Web 服务
    V->>S: 建立 TCP 连接
    S->>D: 新建双向流并发送 OPEN
    D->>M: 准入并创建，提交本地建连
    M->>A: 异步 connect
    M-->>S: OPEN_OK
    V->>S: HTTP 请求
    S->>M: 同一流的字节
    M->>A: 请求字节
    A-->>M: 响应字节
    M-->>S: 同一流反向写回
    S-->>V: 响应字节
```

服务端 accept 后先关闭访客通道的自动读取，记录访客与新流的绑定，发送 OPEN。客户端仅接受已认证会话里合法新流的首个 OPEN。DispatchHandler 根据映射和协议向 MuxPool 申请资源，后者在占位成功后提交业务任务，构造 TcpMux 并发起本地异步 connect。成功后安装双向处理器，先在流上排入 OPEN_OK，再允许本地通道读，保证主动发欢迎语的服务也能工作。服务端收到 OPEN_OK 才启动访客读取。连接失败、超时、任务拒绝或可用 QUIC 流耗尽时，结束该访客并归还已占资源。

| MuxPool 行为 | 首版约定 |
| --- | --- |
| 容量 | 按会话限制总活动数，可分别配置 TCP、UDP 配额；正在建连也占名额。服务端同样限制未完成的开流数 |
| 创建 | 原子地预留名额并在 streamId 表放入 OPENING 记录，根据协议创建一个 TcpMux 或 UdpMux。满额快速拒绝 |
| 命中 | 活动流直接使用通道绑定的 MUX，UDP 数据报按 ID 查表；重复 OPEN 按协议错误结束该流，孤立数据不触发建连 |
| 销毁 | 正常关闭、超时和会话断开共用幂等终止入口，撤销任务、解绑、关闭已创建的通道、释放预算和容量 |
| 复用 | EventLoop、业务线程池、计时器、ByteBuf 分配器长期复用。首版每条流创建一个轻量 MUX，结束即释放，后续以分配剖析决定是否需要复用实例 |

**并发所有权。** DispatchHandler 在所属 EventLoop 校验输入并预留名额，把创建、连接准备及过滤器中可能阻塞的工作提交给有界业务线程池。Netty connect 本身保持异步，任务结果投回所属 EventLoop。每条流的状态只在指定 EventLoop 上修改；跨通道操作调度到目标通道的 EventLoop。任务携带会话标识和原占位对象，迟到结果只有在两者仍匹配时才可安装，否则立即关闭刚建好的本地通道。业务线程池拒绝任务时在原循环完成清理。原始载荷沿通道转发，避免逐包切到业务池。

## 6. UDP 主路径

客户端和服务端建链时协商 QUIC DATAGRAM 能力；申请 UDP 映射时，能力缺失导致该注册批次明确失败。每个 UDP 公网监听器用访客源地址和源端口区分来源；完整关联键含当前绑定和访客地址。这样两个访客查询同一个 DNS 服务时，响应能分别送回各自地址。[RFC 9221](https://www.rfc-editor.org/rfc/rfc9221.html)

1. 收到某来源的第一份数据报，服务端建立一条双向关联流，发送 UDP OPEN。等待就绪时只保留触发开流的首包，计入会话字节预算并设置开流超时。该来源的后续包在准备期间丢弃并计数，其他访客继续使用同一公网监听器。
2. 客户端为该关联创建 UdpMux，打开专属本地 UDP 通道并关联到配置目标。安装 DATAGRAM 路由后发 OPEN_OK。服务端在开流时已经安装反向路由，以容许跨流与数据报的到达顺序不同。
3. 服务端收到 OPEN_OK 后，按下文的发送准入规则尝试提交保留的首包。之后每份 UDP 数据报对应一份 QUIC DATAGRAM，方向由发送端决定。接收端查本会话中的 streamId，将原始载荷写入本地 UDP 通道或用公网监听器发回原访客。超过当下可发送大小（含 8 B 标识）即丢弃并计数，首版不分片。
4. 两端按成功收发更新关联活跃时间。超时、流关闭或复位时清除该关联，释放首包和本地通道。迟到或未知 ID 的数据报丢弃。关闭单个关联时保留共享公网监听器，其他来源不受影响。

### UDP 过载时由谁控制发送

普通 UDP 没有接收窗口。隧道服务端暂停读取公网 UDP socket，只会让数据报在本机接收缓冲里积压，缓冲耗尽后由内核丢包；访客收不到要求减速的窗口更新。客户端向本地 UDP 服务发包时也一样，即使本地写入成功，目标应用仍可能因停读而丢包。端到端减速需要发送应用理解反馈并主动调速。

隧道内的 QUIC DATAGRAM 参与连接级拥塞控制，但没有接收方流控额度。载荷里的 streamId 只用于查找关联，暂停读取该关联的双向流也无法限制对应 DATAGRAM 的到达。[RFC 9221 §5.1–5.4](https://www.rfc-editor.org/rfc/rfc9221.html#section-5.1)

两个转发方向采用相同的过载策略。提交 QUIC 或 UDP 写入前，同时检查每关联和每会话的在途包数及字节预算；额度不足就丢弃当前数据报并记录原因，预算归还后接纳新包。单一访客超额时继续读取共享监听器，其他访客按各自额度处理。应用主动丢包可精确计数；内核接收溢出使用平台提供的 socket 统计单独观测。验收时持续超额发包，检查预算上界、丢包计数及降载后的转发恢复。

### QUIC 暂时发不出去时，当前 UDP 包怎么处理

**首版选择只用一层有界发送缓冲。** 公网访客的请求和本地服务的回包都适用。遇到短暂的拥塞或发包节奏限制，只要 QUIC 传输层还能在给定预算内接纳一份完整 DATAGRAM，就提交一次，由传输层调度。确认传输层已经无法接纳时，立即丢弃当前包；应用层等待重试的包数上限为零。这样可以吸收传输层预算内的短突发，也能限制持续过载时的内存和排队延迟。QUIC 允许发送方在拥塞时延迟发送或丢弃数据报。[RFC 9221 §5.4](https://www.rfc-editor.org/rfc/rfc9221.html#section-5.4)

| UDP 包到达时 | 转发器的动作 |
| --- | --- |
| 关联已就绪，关联和会话都有包数及字节额度 | 在入站侧先预留额度（含 8 B 标识），再跨 EventLoop 投递或编码，防止事件循环的任务队列变成隐形缓存。向 QUIC 提交一次 |
| 额度不足，或传输层明确报告发送队列已满 | 就地丢当前包，释放仍由本方持有的 ByteBuf 和预留额度，分别计数“关联限额”“会话限额”或“传输层拒收”。保留 UDP 关联，共享监听器继续服务其他来源 |
| 传输层已接管该包 | 由传输层完成发送或丢弃。应用层不再持有副本；异步失败只记录一次，不补发。握手期间保留的首包在 OPEN_OK 后也只尝试提交一次 |
| 发送恢复 | 预算归还或传输层通知可写后，重新检查准入条件，接纳随后到达的新包。若绑定只在提交时报告队列满，下一份满足预算的新包可再尝试一次；不为丢弃的包创建定时任务 |

**怎样判断“发不出去”。** 观察 QUIC 数据报发送队列的接纳结果及其容量。底层 UDP socket 可写、关联控制流可写、Netty 写操作成功，这三个信号都不能单独证明 DATAGRAM 已经发上网络。若 Java 写完成只表示 native 队列已接管，则此时只归还 Java 侧预算；native 待发送队列也须有独立、可核验的硬上限。选择传输绑定时应验证队列容量、满载行为和缓冲所有权，再确定发送预算。

**验收。** 对有序号的 UDP 包持续施加 QUIC 发送阻塞，直到传输层队列满。确认应用重试队列始终为空，Java 与 native 待发送量均在各自上限内。解除阻塞后，传输层可发完此前已接纳的包，新包恢复转发；在准入处已记录丢弃的序号不会被补发。再只耗尽单一访客的额度，验证会话尚有余量时其他访客仍可提交。

## 7. 双向背压与内存所有权

一条全双工 TCP 连接有两条独立的数据路径，各含两个本地转发步骤。每一步都由目的通道的写入能力决定源通道何时再读。下表用上传和下载表示字节方向，同一条连接可以同时上传和下载。

| 方向 | 执行位置 | 源通道 → 目的通道 | 何时暂停读取源通道 | 何时可以恢复 |
| --- | --- | --- | --- | --- |
| 上传① | 服务端 TcpVisitor | 访客 TCP → QUIC 子流 | QUIC 发送受限或写入预算用尽，暂停读该访客 TCP | QUIC 恢复可写或预算归还，重新检查发送条件后读访客 TCP |
| 上传② | 客户端 TcpMux | QUIC 子流 → 本地服务 TCP | 本地 TCP 输出达到高水位或预算用尽，暂停读该 QUIC 子流 | 本地 TCP 降至低水位且预算可用，恢复读该子流 |
| 下载① | 客户端 TcpMux | 本地服务 TCP → QUIC 子流 | QUIC 发送受限或写入预算用尽，暂停读本地 TCP | QUIC 恢复可写或预算归还，重新检查发送条件后读本地 TCP |
| 下载② | 服务端 TcpVisitor | QUIC 子流 → 访客 TCP | 访客 TCP 输出达到高水位或预算用尽，暂停读该 QUIC 子流 | 访客 TCP 降至低水位且预算可用，恢复读该子流 |

**压力怎样穿过隧道。** 以下载为例，访客停读后，服务端发给访客的 TCP 写缓冲逐渐填满，下载②停止从子流取数。已授予的 QUIC 流控额度仍可使用。接收端的有限缓冲填满、该流的接收额度停止增长后，客户端向该流发送的进度才会受限；客户端发送侧达到写入上限时，下载①停止读本地 TCP。最终本地服务也会因 TCP 窗口受限而放慢发送。访客恢复读取后，上述环节依次恢复。上传时同理，由本地服务停读触发上传②，再传回上传①。实现需验证停止子流 read 后底层预读有界，并验证同一连接上另一方向仍可在预算允许时推进。[QUIC 流控](https://www.rfc-editor.org/rfc/rfc9000.html#section-4)

每个方向采用独立的手动读循环。OPEN 成功后，首次请求读取前先预留最大读批次，限制单批读取的消息数和字节数；读完成后归还未使用的预留，写完成后归还已使用的额度。目的通道可写性变化、写完成、源通道读完成以及共享预算释放，都触发在源通道 EventLoop 上重新检查。只在该方向仍开放、目的可写、预算可用且没有未完成读请求时发起下一次 read。子流暂停读取时，父 QUIC 通道继续处理协议包、控制流和其他子流。控制流预留独立处理额度，连接级拥塞仍可能推迟所有流。

**首版不设置常规 TCP pendingQueue。** 已经读出的一个有界批次允许进入 Netty 写路径，计入流和会话预算；失败或取消时释放。Netty 写成功表示传输实现接收了写入，不能据此认定访客已经收到。还需配置流级与连接级 QUIC 接收窗口、通道写水位以及 native 缓冲上限。所选 Netty/native 组合是否把流控受阻及时反映为可写性变化，要用停读实验验证。若只能观察到本地写缓冲，则按实际可见水位与在途预算限读，并测量 native 内存上界。UDP DATAGRAM 遵循拥塞控制，过载时执行丢包策略。[QUIC 流控](https://www.rfc-editor.org/rfc/rfc9000.html#section-4) · [Netty 流通道](https://netty.io/4.2/api/io/netty/handler/codec/quic/QuicStreamChannel.html)

**ByteBuf 交接。** TCP 载荷沿用接收缓冲，交给 Netty 写操作后由写路径管理引用。跨回调持有或切片时明确 retain，在拒绝、取消、异常和提前关闭分支释放仍归本方的引用。UDP 小头与载荷可在底层支持时使用组合缓冲。TLS 加密、QUIC 封包、native 接口和内核 socket 之间的实际拷贝次数以剖析为准。以直接缓冲和减少中间数组为首版目标。

## 8. 关闭、心跳、重连与时间轮

| 事件 | 处理及完成条件 |
| --- | --- |
| TCP 输入 EOF | 允许半关闭。该方向已接收的数据写完后向对端发送 FIN；反向继续读，直到回包和反向 FIN 都送完 |
| QUIC 方向 FIN | 待该方向数据写完后关闭对应 TCP 输出方向。两个方向均结束才归还 MUX 名额 |
| 写失败、复位或建连超时 | 原因记录一次，终止对应访客和本地通道，复位相关流并释放资源。可以配置独立的半关闭排空期限 |
| 心跳超时或控制流终止 | 使会话进入 CLOSING，撤销其端口路由并关闭监听器，终止本代活动流，清空注册表和未完成操作 |
| 主动停止 | 停止接入，允许活动 TCP 流在配置期限内排空，到期关闭剩余流，关闭会话并取消重连任务 |

客户端状态按 `DISCONNECTED → CONNECTING → AUTHENTICATING → REGISTERING → READY` 推进。网络故障后进入 BACKOFF，单一重连任务按带随机抖动的指数退避重试，到上限后保持有界间隔。每次新连接都验证服务器身份、登录并重新注册整批映射。通过配置区分可重试故障和持续配置错误，例如错误公钥或被拒绝的端口应报告明确原因。旧 TCP 字节流随旧连接结束，访客可发起新的连接。

双方以单调时钟跟踪有效会话活动；空闲时在控制流发送带序号 PING，匹配 PONG 更新探活状态。配置上心跳间隔小于应用失活期限，并与协商的 QUIC idle timeout 协调，给调度和往返延迟留出余量。

每进程共享一个 HashedWheelTimer，调度登录、注册、开流、UDP 空闲、排空、心跳检查和重连期限。时间轮线程只投递事件，所属 EventLoop 再核验会话代次、对象身份和最新截止时间。正常关闭主动清理，时间轮处理失联与漏掉的结束事件。服务端释放绑定采用条件删除，监听器关闭完成后才解除端口预留，旧任务不能撤销新会话的绑定。会话关闭与异步 bind 同时发生时，迟到的监听器立即关闭。

## 9. 实施顺序和验收

按可独立验证的纵向路径推进。新协议两端配套发布，联调期间使用独立的 QUIC 入口和测试映射端口。切换正式端口前先排空旧监听器；回退时先释放新监听器再恢复原监听，访客重新连接。

| 阶段 | 交付 | 通过条件 |
| --- | --- | --- |
| 1. 协议与传输 | 消息编号和样例、编解码器、SPI 装配、QUIC/TLS、控制流登录 | 双端互解样例；拆帧、粘帧、超长帧和未知版本处理正确；错误公钥及错误凭据均无法注册端口 |
| 2. TCP 纵向闭环 | 静态映射注册、真实监听、OPEN、MuxPool、双向转发和半关闭 | 两个浏览器连接同时访问同一公网端口，各自收到正确响应；输入 EOF 后仍收到完整响应；本地拒连只结束对应流 |
| 3. 背压与资源上界 | 四段转发的暂停与恢复、会话预算、写水位和失败清理 | 持续上传时让本地服务停读，分别观测上传②、①暂停；持续下载时让访客停读，分别观测下载②、①暂停。测试数据量须超过链路窗口和相关缓冲总量。两组均检查恢复后的字节顺序和完整性，流级受限时测试反向流量和同会话的另一条流仍可推进，并核对堆、直接内存及 native 内存上界 |
| 4. UDP 闭环 | UDP 监听、关联流、DATAGRAM、容量限制和超时 | 两个来源互不串包；空包可通过，过大包和过载丢包可计数；旧数据报不能复活超时关联；TCP/UDP 同号端口可分别注册 |
| 5. 故障与重连 | 时间轮、心跳、退避、会话撤销、运行指标 | 强制断网、杀进程、注册到一半失败、池满、建连中断开、旧回调晚到均可重复测试；新会话可重新占用端口；清理后监听器、活动流、在途预算和 ByteBuf 引用恢复到基线 |

验收记录至少包括会话状态、已绑定端口、正在建连和活动的 TCP/UDP 数量、拒绝原因、两方向未完成写入字节、暂停读取时长、UDP 丢包原因、重连次数与关闭原因。使用 sessionId、streamId 和映射 ID 关联两端日志，逐流标识仅用于日志和跟踪。性能比较使用相同载荷、并发、RTT 和丢包条件，分别记录吞吐、尾延迟和内存峰值。

## 附录：QUIC 隧道重构的原始提示词

以下按讨论顺序保留作者的八次提问和要求。

### 1. 提出端口映射、QUIC 长连接和 MUX 分层

> 唉，怎么说呢，这个纯vibe coding出来的作品我感觉可读性以及跟我设想出来的差距有点大，我想的是，client启动的时候，本地一个端口对应服务器一个端口，把这些信息需要传过去，然后和server那边建立一个长连接就够了，把本机需要的远端端口在服务器那里记录一下和这个长连接的映射，然后client作为一个代理，底层可以使用一个客户端池子，比如多个MUX，client到时候只负责分发数据给不同的MUX，MUX负责连接，传输数据，断开连接等等，区分的话应该就是采用streamid，比如不同的外部链接访问某一个远端端口，转发到这里之后，可以使用streamid判断是否需要MUX建立新的连接，具体就是拿streamid看能不能找到MUX，整个MUX可以像线程池那样弄一个MUX池，不要频繁的创建和销毁了，没有的话就去创建新的MUX然后负责这个链接，之后的话就是注意这个TCP，UDP，服务端那边的端口需要根据配置去支持，MUX这边创建的时候也一定要需要根据TCP还是UDP来创建，配置动态刷新之后再说。
>
> 那么接下来我说一下我的架构啊，首先客户端根据服务器资源包装成一个invoker，这个invoker是一个责任链构成的对象，通过SPI加载，可以在真实的底层nettyclient前面加一些前置处理，比如日志处理，限流等过滤器，最末端才放NettyClient，这个NettyClient负责建立长连接，并且基于TLS握手的加密通信，所以常驻ssl处理器，刚开始的时候tls握手完毕之后，再进行登陆认证，成功之后再更换这个DispatchHandler，负责管理MUX，MUX池子一定要做好，负责管理MUX的创建和销毁，模仿线程池，哦对了，这个DispatchHandler会把创建mux，连接之类的操作丢给业务线程池，然后mux把数据什么的通过通道写回远程服务端，远端服务端通过streamid找到通道写回。这个长连接我建议使用quic，每个流相当于也对应了远端每一个新连接，streamid也可以复用，通过这个流给他写回去，要能够自动重连，心跳稳定建链，同时要能够自动背压，什么意思呢，我注意到服务端也好，客户端也好，每一个流会有一个pendingqueue来缓冲暂时无法写入到quic用户态缓冲区的数据这个pendingqueue是有界的，所以要在满的时候自动背压，停止发送数据，或者说更好的办法是不依靠pendingqueue，在无法写入到quic用户内核栈的时候，就开始背压，等到quic内核态可以写入的时候再次正常传输数据。然后就是这个数据一定要是加密传输的，可以模仿这个dubbo自定义协议，序列化器，在编解码器中对于数据进行加密传输，私钥公钥在服务端生成，然后公钥我到时候自己去拿，服务端同样也要做这样的处理，服务端和客户端书写的时候都要尽量避免数据频繁的拷贝，可以使用Netty中的用户态和内核态的零拷贝方案来处理，不过到时候遇见了再说
>
> 服务端的话其实我感觉相对来说会简单一点，首先就是启动，暴露这个登录认证的端口，同样是配置ssl处理器，登录认证处理器，然后根据传过来的配置和信息分配端口，建立各种映射，要正确开放并且监听对应传输层协议的端口，streamid生成也应该是采用成熟算法生成全局唯一id，传输数据的时候应该携带streamid，传输层协议等信息，才能创建对应的MUX，所以架构就是服务端本身也是一个责任链模式的invoker，末端就是NettyServer，在tls握手，登录认证之后，编解码，加解密之后，处理client带来的配置，分配端口，建立映射，让到时候连接远程开放端口的时候可以找到对应的通道并且发送过去，要注意监听的时候要注意传输层协议，streamid生成，都要在消息对象中说明清楚，连接关闭这一块逻辑一定要写对，同时要用时间轮算法定时清除死掉的连接作为兜底。
>
> 根本不想要用ssh这种东西，我觉得这是一个错误的，狭隘的做法，如果我想要看页面什么的岂不是无法立刻在浏览器打开？
>
> 懂我的这套架构吗

### 2. 对照现有实现评价架构

> 我这个架构比现在好多了吧

### 3. 确认对象池取舍，决定按新架构重构

> 可以，对象池按照你说的来，然后按照我的方案给出一份清晰详细的改造文档，不要被原先的代码干扰了，我这次就是要做一个大重构的，就严格按照我的方案设计架构，分层，开始吧，md文档

### 4. 追问反方向的背压

> 你这个双向背压这一块怎么只有tcp-》quic的啊

### 5. 确认普通 UDP 的流控边界

> 是不是没办法对udp进行背压啊这么说，因为访客udp是无法通过滑动窗口来控制流量的啊

### 6. 确定 QUIC 发送受阻时的 UDP 处理策略

> 那你说quic内核无法再发送数据的时候，udp那边的数据最好怎么处理，你补充一个最优方案在对应的位置，谢谢了

### 7. 多连接分摊客户端数据面 EventLoop

> 缓冲可以继续保留，然后针对第二点的数据面并行度，当前是client端只有一个eventloop，因为一个连接只能绑定到一个eventloop上面，所以也就导致了所有的连接，数据传输都只能让这一个eventloop来处理，确实会导致这个瓶颈，如果可以把这些工作散布到不同的eventloop上面，这个性能就可以大大的提升了，但是如何把这一个连接不同流的管控散布到不同的eventloop当中呢，能不能根据streamid来取模分配给不同的eventloop呢，然后去执行连接，数据传输等一系列操作呢，但好像不太现实，因为根本没有经由boss去分配绑定具体的channel,所以我想着是通过配置让客户端能够同时建立多条链接，然后取模选择连接通道，传递过来，每一个连接有一个MUXPool，服务端推送过来，就直接找，主要还是在服务端选择对应的通道，生成流推送到客户端，客户端本身有muxpool可以找到mux，mux中有stream通道可以写回，然后水平扩展分担了众多事件，服务端那边根据clientid能够拿到session集合，访客过来之后就可以根据映射找到客户端的id，然后找到session集合，然后取模或者轮询什么的选择session，之后创建流并且在session中的map里面建立流id和访客连接的映射关系，大概思路就是这样子了，然后你把我的提示词再补充到"E:\内网穿透基础设施\docs\QUIC端口隧道重构设计.md"文件最后，然后开始执行实施并且测试验收，性能对比，严格按照sdd开发规范，开始吧

### 8. 追问端口 → clientId → session 的简化模型

> 不是，我看这个好像跟我的设想不太一样啊，就是我的预期是访客过来，根据访客监听的端口找到clientid，clientid再去sessionregistry找到session集合，session创建流对吧，然后在内部维护的一个streamid和访客映射map中存入映射，之后推送数据什么的，数据回来之后经由stream的处理器处理，可以根据这个streamid就能找到访客，然后访客中的远程通道就可以美滋滋的写入了对吧，就这么简单一个模型你为什么有这么多bingding，registry呢，怎么做到的我想问

**解答：**

你的模型本身是对的，数据路径就是这几步。`BindingRegistry` / `PortBinding` 不是额外的转发层，它们只是把“端口属于谁、这个端口当前有哪些会话”这件事单独放了一个对象。热点路径没有经过它们两次。

#### 8.1 你描述的路径在代码里的对应位置

以 `tcp:18080`、clientId=`office`、4 条连接为例：

```text
访客 connect 18080
  → PortBinding.listener                     // 这个端口的唯一监听器
  → binding.clientId = office                // 端口 → clientId
  → binding.members = [s1, s2, s3, s4]       // clientId 下、注册了这个端口的会话集合
  → select(false) 轮询选出 s2
  → s2.connection().createStream(...)        // s2 创建 QUIC 双向流
  → s2.attach(flow, streamId)                // streamId → 访客流
  → 发送 OPEN(streamId, mappingId)
```

对应代码：

- 端口到 clientId：`BindingRegistry` 的 key 是 `protocol:port`，value 是 `PortBinding`，`PortBinding` 里保存 `clientId` 和 `members`（`../quic-port-tunnel-v2/src/main/java/tunnel/quic/server/binding/BindingRegistry.java`、`PortBinding.java`）。
- 选会话：`PortBinding.select()` 在 `members` 里轮询可用的会话。
- 建流和登记：TCP 的 `TcpVisitor.start()` 在选中的 `ServerSession` 上 `createStream`，流初始化时 `session.attach(this, streamId)`。
- 客户端回来：客户端对应连接的 `DispatchHandler` 收到流，交给该连接的 `MuxPool`，`TcpMux` 再写本地目标。

所以并不是“先查 SessionRegistry，再查另一个表”的两段式；`PortBinding.members` 就是“clientId 的会话集合”中，**注册了这个端口的那部分**。`SessionRegistry` 仍然存在，负责 clientId 的活动会话上限和登录/注销。

#### 8.2 TCP 为什么不需要每次按 streamId 查访客

TCP 的返回路径更直接：

```text
QUIC stream 的 Leg.channelRead0(bytes)
  → destination.writeAndFlush(bytes)   // destination 就是这个流的访客 Channel
```

`TcpVisitor` 对象本身同时持有 `visitor` Channel 和 `stream`，它的 `Leg` 处理器直接写回访客，不需要每个包再查一次 map。`streamId → flow` 仍然登记在 `ServerSession.flows`，主要用于生命周期、计数和清理。

UDP 才真正每次都要按 streamId 查：

```text
QUIC DATAGRAM(header: streamId + payload)
  → ServerSession.channelRead
  → flows.get(streamId)
  → UdpAssociation.receiveDatagram
  → association 的访客 DatagramChannel.write
```

因为 UDP 没有“一条连接一个 handler”的天然绑定，DATAGRAM 头里必须带 streamId，回来时只能靠这张表找访客。这正是你说的那个 map。

#### 8.3 为什么还需要 BindingRegistry 和 PortBinding

如果只支持**一条连接**，确实可以全部塞进 `ServerSession`：session 自己 listen、自己保存映射、自己选自己。现在的实现会多出对象，是因为要支持 **N 条连接共享同一个公网端口**：

| 组件 | 它只做一件事 | 何时使用 |
| --- | --- | --- |
| `SessionRegistry` | clientId → 活动会话列表，限制 `sessionsPerClient` | 登录、注销 |
| `BindingRegistry` | `protocol:port` → `PortBinding` 的全局预留表；整批 bind、冲突检测、失败回滚 | 只在 REGISTER 时 |
| `PortBinding` | 一个已发布端口的监听器 + clientId + 成员会话 + `select()` | 访客进入时 |
| `ServerSession.flows` | streamId → 访客流 | UDP 数据报、清理 |
| `TcpVisitor` / `UdpAssociation` | 单个访客的流生命周期 | 数据面 |

关键点是：**公网端口是全局资源，不能每个会话各 listen 一次**。否则 4 条连接注册同一个 18080，后 3 条会直接 `BIND_FAILED`。所以需要：

1. 一个全局表保证 `tcp:18080` 只创建一个监听器 —— `BindingRegistry`；
2. 一个对象持有这个监听器和成员集合，决定访客轮询到哪条连接 —— `PortBinding`；
3. 成员退出时，只有最后一条连接离开才关闭监听器、释放端口。

`BindingRegistry` 不在访客热路径上，它只在 REGISTER 事务里出现。访客到达后只经过 `PortBinding.select()` 和 `ServerSession`，不会每包穿过 registry。

`PortBinding.members` 和 `SessionRegistry.sessions(clientId)` 内容有重叠，但语义不同：后者是“这个 clientId 当前所有活动会话”，前者是“这些会话里，注册了当前端口、还没排空、还有名额的子集”。如果访客时直接查 `SessionRegistry`，还要再过滤映射和状态；现在把这份子集维护在端口上，选会话就是一次轮询。


所以模型没有变，还是“端口 → clientId → 会话集合 → 选一个 session 建流 → streamId/flow 映射”；`binding` 就是端口那一层的状态对象，`registry` 是它的全局表。真正多出来的复杂度来自“多条连接共享一个 listener”，不是转发路径本身。

## 所以结论就是，数据面流程、连接池、每连接 MuxPool、端口→clientId→会话集合、选会话建流、streamId映射和写回路径，都是你的架构；没有任何偏差！！！！！！！

## 9. 追问：放弃 QUIC 内置 TLS，改为应用层自行加密

> quic本身滑动窗口，ack这一块已经做了够多的优化了，各种新算法，批量ack，sack等等我在网上看的时候已经全部融会贯通了，所以我觉得本质不在quic内核优化怎么样，包括tcp他最终也是要经历用户态先刷新到channeloutboundbuffer，然后再刷新到内核的，quic无非也就是在多了一层quic用户态内核缓冲区，然后再弄到channeloutboundbuffer当中的，拷贝数目这一块应该就是相差无几的，那你这么说tcp socket还有滑动窗口等约束呢，想flush还不一定能flush呢，人家udp的channeloutboundbuffer想flush的时候可没有约束的，所以这一块也绝对不是性能瓶颈。我想可能就是分片分的太多了，同时对每个分片再逐一的这个加密这一块我觉得还是太过于耗时了，分片这一块必须要两端中的链路都必须提升分片阈值，要不然很难实现，所以我们能做的就是这个加密耗时，同时也是我觉得最耗时的地方，所以我想的是我们摒弃quic这个自带的tls加密，我们自己在数据层面加密，什么意思呢，我们把这个加密自己模仿tls加密实现，即对称和非对称加密联合实现，同样也是公私钥，只不过是放在了处理器当中，编解码数据之前自己对数据进行加密，然后底层quiche不再管这个AEAD，只负责拆包，可靠传输即可，你懂我的意思吗，可以实现吗

**解答：**

#### 9.1 概念成立，但标准 QUIC 关不掉 AEAD

这个方案等价于把 QUIC 降级成“可靠 UDP 传输层”：quiche 只做拆包/重组、ACK、重传、拥塞控制、多路复用，TLS 握手和 AEAD 上移到自己的 handler/codec。概念上成立，但标准 QUIC 不允许这样配置：

- QUIC v1 的握手和密钥导出**强制使用 TLS 1.3**（RFC 9001）；包保护密钥和头保护密钥都从 TLS secrets 经 HKDF 派生。
- TLS 1.3 标准 cipher suite 全是 AEAD，**没有 NULL cipher**；quiche/BoringSSL 没有生产可用的“关闭加密”开关。
- 头保护也依赖密钥；去掉后包格式就变了，不再是标准 QUIC，两端都必须是私有实现。
- Netty 的 `QuicCodecBuilder` 只是薄封装，改不了 native quiche 的包保护逻辑。

因此只有两条路：fork quiche/BoringSSL 并重编 Netty native；或者换一个非加密的可靠 UDP 库（KCP、SRT、UDX）自己补多路复用和拥塞控制。前者维护成本高、失去互通，后者等于新协议。

#### 9.2 实测加密成本只占约 4%

在远端（CPU 带 AES-NI）用 AES-128-GCM 做单包微基准：

| 明文大小 | 每包耗时 | 吞吐 | 242 Mbps 下所需 CPU |
| ---: | ---: | ---: | ---: |
| 1350 B | 1.20 µs | 1.12 GB/s | 约 0.027 核/方向 |
| 16 KiB | 6.35 µs | 2.58 GB/s | 约 0.009 核/方向 |

242 Mbps、1350 B/包约 22,400 包/秒；每包加密一次、解密一次，合计约 **0.054 核**，只占实测 QUIC 总 CPU 1.367 核的 **约 4%**。头保护只处理几个字节，成本更低。即使把 BoringSSL 调用、nonce 派生等开销放大几倍，去掉 AEAD 的收益上界也只有几个百分点，不足以解释 1.95 倍的 CPU/Mbps 差距。

#### 9.3 61 µs/包的成本在数据路径，不在算法

按实测 1.367 核、22,400 包/秒折算，两端合计约 **61 µs CPU/包**；而加密只占 1–2 µs。其余成本在 native↔Java 拷贝、`ByteBuf` 分配、Netty pipeline、epoll/系统调用、ACK/定时器/拥塞控制、流复用和线程切换。QUIC 的 ACK/SACK/CC 算法本身不是瓶颈，瓶颈是这些算法在用户态逐包执行的实现成本。

远端火焰图（1500 请求预热、1000 请求、16 并发）进一步显示，EventLoop 内约 31.6% 在写本地 TCP 的 `__write`，22.2% 在 Netty QUIC 逐包 Java 处理，17.5% 在 UDP `sendto`，15.4% 在 quiche 原生接收（解密、解析、流拷贝），`recvfrom` 只有 1.9%；纯 AEAD 约占总 CPU 4%。完整文件见 `../quic-port-tunnel-v2/evidence/flame/server.svg` 和 `client.svg`。

TCP 的写路径确实也是 `ChannelOutboundBuffer → 内核`，但内核还承担分段、GSO/TSO、校验和卸载、重传、ACK 生成，接收侧有 GRO 合并；QUIC 把逐包工作搬到了用户态。UDP 发送缓冲没有应用层流控，但 QUIC 自己仍有 cwnd 和接收窗口，UDP 缓冲满也会 `ENOBUFS`/丢包；flush 快不等于吞吐高，CPU 才是限制。

#### 9.4 如果仍要做，收益与代价

- **应用层加密**仍要付同样的 AES-GCM 成本，唯一实质收益是可按 16 KiB 一条记录加密，把每字节加密成本从 0.89 ns/B 降到 0.39 ns/B；绝对值约 1% CPU。还要自己实现握手、HKDF、nonce/序号、重放窗口、密钥更新，并增加帧头和缓冲，容易把省下的吃掉。
- **fork quiche 做 null AEAD** 技术上可行，但要同时去掉包保护和头保护、重写包格式、重编 native、两端私有，维护成本远高于预期收益。
- **换 KCP/SRT + 应用层 TLS-like** 等于新协议；SRT 自带 AES，可配置，但多路复用、CC 和 Java 集成都要重新做。

火焰图已确认加密只占约 4%，瓶颈在逐包系统调用、Netty pipeline 和拷贝，因此不动传输层加密。按收益排序的优化是：部署侧放宽 UDP 缓冲、提高 `maxDatagram`（WAN 1452/按 PMTU，LAN/回环 8–16 KiB）、服务端多 socket/`SO_REUSEPORT` 分摊 EventLoop、批量 syscall 与写合并、`tcpChunk` 调整、BBR 类拥塞控制。这些已落地并复测，结果见 §10.1。


## 10.结论：最终的优化方案

> 所以这个速度慢我觉得还有一点是因为系统调用次数增多了，原先一大块数据能直接写入内核，内核参与分包，可靠传输，现在交给用户态管理了，用户态拆分的每个包都要经过系统调用，可靠传输补发重传也需要系统调用，所以这一块也占用了大量的时间，如果说能够让包拆分的少点或者说也能像tcp那样每次都可以往内核中写入十几kb的数据的话，把多次系统调用合并成一次，效率应该也能得到提升，可惜由于quiche的限制和封装，我们可能没办法做到了，又或者说我们可不可以利用channeloutboundbuffer先暂存，到达一定数量之后再flush刷新发送出去呢，这些都有待考究。。。。。。。。。。。。。反正目前是先把udp缓冲区扩大一下，然后服务端那边也支持多eventloop，水平扩展分担一下来处理连接，数据传输等操作和行为。。。。。。。。
### 10.1 实现与实测：把“拆包少一点”和“多 EventLoop”落地

上述判断已按以下顺序落地：

1. **部署侧 UDP 缓冲**：远端持久设置 `net.core.rmem_max=4194304`、`net.core.wmem_max=4194304`、`net.core.netdev_max_backlog=16384`；代码给 QUIC UDP socket 设置 4 MiB `SO_RCVBUF/SO_SNDBUF`。
2. **服务端多 EventLoop**：`limits.ioThreads>1` 时每个 EventLoop 用 `SO_REUSEPORT` 绑定一个同端口 UDP socket，内核按四元组把连接固定到某个 socket；连接内状态仍只在该 EventLoop 修改。要求 Linux + JDK 17，不支持时启动失败。E2E 已断言至少两个 EventLoop 承担已认证会话。
3. **`maxDatagram` 可配置**：QUIC 单个 UDP 载荷上限不再固定 1350。WAN 用 1350/1452；回环/LAN MTU 足够时用 8192/16384。同步处理 Netty `NioDatagramChannel` 默认 2048 B 接收缓冲，超过 2048 时改用对应大小的 `FixedRecvByteBufAllocator`。
4. **批量本地 TCP 读写**：`tcpChunk` 最大 64 KiB；服务端 `TcpVisitor`/客户端 `TcpMux` 每次预留 4×chunk，连续 `write`，在 `channelReadComplete` 合并一次 `flush`；`maxMessagesPerRead` 从 1 提到 4。
5. **附带修复**：`FixedRecvByteBufAllocator` 只在 `maxDatagram>2048` 时安装；对 1350/1452 保留 Netty 默认配置，避免显式覆盖带来的吞吐回退。

远端 2 vCPU 同机回环，1500 请求预热 + 1000 请求、16 并发、128 KiB 双向回显：

| 配置 | 吞吐 Mbps | p95 ms | 合计核 | Mbps / 核 |
| --- | ---: | ---: | ---: | ---: |
| 旧版 0.4.1 TLS/TCP | 605.1 | 95.6 | 1.716 | 352.6 |
| QUIC 基线：1 连接 / 单 EventLoop / 16K / 1350 | 256.4 | 181.7 | 1.451 | 176.7 |
| + 2 连接 / 服务端 2 EventLoop / 16K / 1350 | 270.9 | 173.9 | 1.540 | 175.9 |
| + `tcpChunk=64K` / 1350 | 266.7 | 179.0 | 1.566 | 170.3 |
| + `maxDatagram=1452` | 299.6 | 175.1 | 1.581 | 189.5 |
| + `maxDatagram=8192` | 498.6 | 117.2 | 1.632 | 305.5 |
| + `maxDatagram=16384` | 628.2 | 95.3 | 1.608 | 390.7 |

结论：

- 服务端多 EventLoop 在 2 vCPU 上约 0–13%（相邻轮次约 +6%），方向为正但受核数限制，不能线性扩展。
- `tcpChunk` 16K→64K 在该负载下没有可测收益；“连续 write + 读完成 flush” 是正确方向，但 1350 B 时瓶颈仍是 QUIC 逐包路径。
- **真正把差距抹平的是减少 QUIC 包数**：1350→16384 使 128 KiB 从约 97 个包降到约 8 个，`recvfrom`、`sendto`、quiche 解析/解密、Netty 逐包交付和本地 `write` 次数同比例下降。回环/LAN 大 MTU 下调优后 628.2 Mbps / 1.608 核，旧版 605.1 Mbps / 1.716 核，QUIC 吞吐 +3.8%、每核效率 +10.8%、p95 95.3 ms 对 95.6 ms。2 vCPU 与其他容器争用明显，16 KiB 同配置重复轮次在 540–628 Mbps 波动；表中与旧版取自同一时间窗口，方向稳定。
- 32 KiB 反而回落到 536.5 Mbps；更大的 UDP 载荷可能触发 IP 分片/重组或 quiche 内部批量开销。
- 16 KiB/8 KiB 只适用于回环或 MTU ≥ 16 KiB 的 LAN；以太网/WAN 必须保持 1350/1452，且两端 `maxDatagram` 一致，否则会被 IP 分片。公网 WAN 尚未验证。
- 测试：Windows 23 项 e2e 通过 + 1 项 `SO_REUSEPORT` SKIP（JDK 11）；远端 Linux 24 项 e2e 全部通过（含服务端 2 EventLoop、40 MiB 双向背压、UDP、断网重连）。原始数据见 `../quic-port-tunnel-v2/evidence/remote-tuned-*.json` 与验收 §4.10。

### 10.2 WAN 条件复测：MTU 1500 + netem

§10.1 的 628 Mbps 依赖回环 65536 MTU。把 `lo` MTU 固定为 1500，并用 `tc netem` 加时延/丢包后，128 KiB 回显、32 并发的结果：

| RTT | QUIC 1452 Mbps | 旧版 TCP Mbps |
| ---: | ---: | ---: |
| 0 ms | 201.1 | **505.6** |
| 40 ms | 91.8 | **133.8** |
| 80 ms | 54.4 | **68.5** |
| 160 ms | 27.2 | **34.3** |

- 干净链路、MTU 1500：旧版 TCP 在 32 并发下仍快 1.3–2.5 倍；16 并发、≥80 ms RTT 时接近持平。QUIC 的 p95 在高并发/高 RTT 下更差。
- 丢包（RTT 80 ms、8 并发）：0.5% 丢包 QUIC 13.2 vs 旧版 5.3 Mbps；1% 丢包 QUIC 10.1 vs 旧版 3.2 Mbps。旧版在 1% 丢包、16 并发下超过 10 分钟未完成；QUIC 同条件约 17.5 Mbps。
- 大 `maxDatagram` 在 MTU 1500 下会 IP 分片：8192/16384 约 57–59 Mbps、CPU 约 1.2 核；1452 为 66.1 Mbps、0.488 核。WAN 不应超过路径 MTU。
- 多连接、服务端 `ioThreads=2`、`tcpChunk=64K` 在 WAN RTT 下只有约 5–7% 的边际收益。

结论：回环/LAN 大 MTU 下 QUIC 可与 TCP 持平略优；WAN MTU 干净链路上 TCP 仍更快；丢包链路下 QUIC 明显更好。协议选择应基于链路质量，而不是单一吞吐数字。完整数据见 `../quic-port-tunnel-v2/evidence/wan-comparison.md`。


## 附录：传输抽象需求原文（2026-12-09）

### 需求一：双传输模式与接口抽象

```text
然后关于你这个长连接同时支持tcp/tls和quic/tls这两种模式，通过参数可以直接选择并且切换，我想的是这样子的，当然可以实现，而且应该可以很优美的实现，首先就是我们当前服务端和客户端都是invoker，哦，客户端现在应该是一个clientpool，然后创建多个invoker，invoker末端要么是nettyclient，要么是nettyserver，这个client和server我觉得可以支持spi加载，或者通过策略模式根据参数来选择创建不同的实现类，相当于把BettyClient和server抽象成一个传输接口，专门负责管理传输数据的，然后我们再具体实现这旧版tcp和这个新版quic的client和server，client方面的话，继续保留clientpool，就是http2那种模式呗，也是用dispatchhandler来streamid创建并且建立和MUX的映射，然后通过stream通道写回，server端同理，类似http2的基于tcp协议来书写，多个eventloop来处理，建连过程是一样的，根据端口找到clientid，找到session，然后session创建流并且建立streamid和访客的映射，数据返回之后stream通道的处理器可以通过streamid找到访客，直接使用访客通道写回数据。总的来说就是两种实现的流程和套路是一模一样的，但是有个问题需要注意，那就是原先session类，MUX，访客类中的那些quicstream也好quicchannel也好，这些不再适配tcp的http2模式了，需要把这些紧紧贴合quic的东西也抽取出来，弄成一个通用接口，然后到时候统一用这个接口作为通道类型，这个在双方启动的时候也可以通过策略模式根据参数来选择赋值，就看你是想选择spi加载还是策略模式了，你说呢
```

### 需求二：TunnelChannel/TunnelConnection 与实施顺序

```text
是这样子的，把streamchannel抽象成tunnelchannel，quicchannel抽象成tunnelconnection，Nettyclient和nettyserver分别抽象成不同的接口即可，不要用transport直接全部涵盖了，tcp/tls这一块反正就是tcp+内部多条流结构，streamid区分数据归属，不一定非要严格遵守http2的规范，策略和工厂模式就够用了，然后先把我们这两段提示词都添加到那个文档的末尾，然后就先接口化QUIC，跑通测试，再加TCP/TLS吧，完成之后再跟我说话，开始吧
```
