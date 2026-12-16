# 架构规格（SDD-02）

## 1. 分层与包边界

依赖方向：`bootstrap` → `client.session` / `server.session`；会话层 → `client.mux` / `server.binding` / `server.forward`；业务层 → `protocol` 与 `transport.quic`；`core.spi` 被两端启动层装配。`protocol` 只依赖消息值类型，不依赖 Netty 通道。

| 包 | 核心对象 | 职责 |
| --- | --- | --- |
| `core.spi` | `Invoker`、`Filter`、`FilterProvider` | 构造两端操作责任链，传递上下文与异步结果 |
| `protocol` | `ControlMessage`、`Open`、`OpenResult`、`DatagramHeader`、`Codec`、`MappingSpec`、`ErrorCode` | 线格式、序列化、长度/版本/字段校验 |
| `transport.quic` | `NettyClient`、`NettyServer`、`QuicChannelAdapter`、`Tls`、`DatagramSender`、`RetryTokens`、`UdpSocket` | QUIC/TLS 建链、建流、数据报、可写事件、半关闭 |
| `client.session` | `ClientSession`、`DispatchHandler` | 登录、注册、重连、接收已认证会话的新流和数据报 |
| `client.mux` | `MuxPool`、`Mux`、`TcpMux`、`UdpMux` | 准入、创建本地通道、双向传输、预算、终止 |
| `server.session` | `ServerSession`、`SessionRegistry` | 认证后的会话所有权、心跳、会话结束清理 |
| `server.binding` | `BindingRegistry`、`PortBinding` | 授权、占用并监听端口，维护监听器到会话的路由 |
| `server.forward` | `ServerFlow`、`TcpVisitor`、`UdpAssociation` | 访客通道、流绑定、回写和流级清理 |
| `bootstrap` | `Main`、`Settings`、`Runtime` | 读取配置，装配 SPI、EventLoop、业务线程池和共享时间轮 |
| `panel` | `PanelServer`、`PanelSource`、`ClientPanelSource`、`ServerPanelSource`、`PanelPublisher` | 只读 HTTP/SSE 面板；按 EventLoop 投递采集快照，缓存并脱敏 |

## 2. 并发与所有权

- 每个进程一个 `Runtime`：一个 `MultiThreadIoEventLoopGroup` 承载 QUIC 通道、子流、监听器和本地通道；一个有界业务线程池只执行建连准备、监听器创建等可能阻塞的工作；一个 `HashedWheelTimer` 统一调度期限。`limits.ioThreads` 控制 EventLoop 线程数，默认客户端等于 `connections`、服务端为 1。
- 客户端每个 `ClientSession`（一条连接）在构造时绑定一个固定 EventLoop。该连接的父通道、控制流、子流、DispatchHandler、MuxPool、本地 TCP/UDP 通道以及所有期限都投递到这个 EventLoop，状态只在其中修改。
- 服务端 `ioThreads=1` 时只有一个 UDP 监听 socket；`ioThreads>1` 时每个 EventLoop 各绑定一个同端口 UDP socket（`SO_REUSEPORT`，需要 Linux 与 JDK 17），内核按四元组把一条 QUIC 连接固定到其中一个 socket。该连接的 `ServerSession`、其子流和状态仍只在所属 EventLoop 上修改；端口监听器和访客通道可在不同 EventLoop，跨线程操作投递到目标通道。`SO_REUSEPORT` 不可用时启动失败，不会静默退回单 socket。
- 业务线程池任务返回目标 EventLoop 后才能安装结果。客户端每次重连创建新一代连接对象；所有异步回调携带代次和对象引用，安装前校验二者仍是当前值，否则关闭迟到创建的资源。
- 服务端异步 bind / createStream 返回后校验会话未关闭、绑定仍被该会话持有；端口预留使用条件删除。`BindingRegistry` 的组加入/退出和预留表用同步保护，因为不同连接的 REGISTER 可能并行进入业务线程池。
- 原始载荷在通道上直接转发，不逐包切业务线程池。`Metrics` 可被多个客户端 EventLoop 更新，读写加同步。
- 面板与隧道数据面隔离：`PanelServer` 使用 JDK `HttpServer` 的独立 daemon 线程池，`PanelPublisher` 单线程定时采样。快照读取通过 `EventLoop.execute` 投递到每条连接的所有者线程，等待上限 1 s；未就绪的连接以 `unknown` 降级。HTTP/SSE 线程不直接读写会话、绑定或预算字段，也不阻塞 EventLoop。最新快照字节与版本号由发布器持有，轮询与 SSE 共享缓存，同一时刻最多一个采样在途。

## 3. 客户端对象关系

```text
ClientPool (N 条连接，N = server.connections)
  └─ ClientSession[link i] (固定 EventLoop Li + 状态机 + 控制流 + 心跳 + 重连)
       └─ ConnectionGeneration (每次重连一代)
            ├─ QuicChannel (绑定 Li)
            ├─ DispatchHandler (父通道数据报 + 子流入口)
            └─ MuxPool
                 ├─ TcpMux  (本地 TCP ⇄ QUIC 双向流)
                 └─ UdpMux  (本地 UDP ⇄ QUIC DATAGRAM)
```

`ClientPool` 为每条连接分配一个 EventLoop，并同时启动/停止全部 `ClientSession`；就绪表示全部连接都已 READY。每条连接独立登录、注册、心跳和重连，互不共享控制流或 MuxPool。

`ClientSession` 在 LOGIN_OK 后、发送 REGISTER 前安装 `DispatchHandler`，因此 `OPEN` 可以早于 `REGISTER_OK` 到达。`DispatchHandler` 只接受 `REGISTERING`/`READY` 状态下、属于当前代次、首帧为合法 `OPEN` 的双向流。服务端把某个访客的 `OPEN` 发到哪条连接，就由该连接的 `MuxPool` 处理；客户端不需要按 streamId 跨连接取模，因为 streamId 只在所属连接内唯一。

`MuxPool` 的准入在连接 EventLoop 完成：检查会话未关闭、TCP/UDP 配额和 opening 上限；原子占用名额并写入 `streamId → Mux` 表；满额立即让 `DispatchHandler` 回 `OPEN_ERR CAPACITY`。`TcpMux`/`UdpMux` 随后把本地建连/绑定提交业务线程池，结果回到同一 EventLoop 后再次校验占位对象；本地通道用 `Bootstrap.group(connection EventLoop)` 固定到同一线程。

## 4. 服务端对象关系

```text
SessionRegistry (clientId → List<ServerSession>，上限 sessionsPerClient)
  └─ ServerSession (每个 QUIC 连接一个)
       ├─ BindingRegistry
       │    └─ PortBinding (每个 protocol:port 唯一监听器 + 成员会话集合)
       │         ├─ TcpVisitor  (选中成员会话 → 在该会话建流)
       │         └─ UdpAssociation
       └─ Map<streamId, ServerFlow>
```

`PortBinding` 只向转发层暴露已提交（published）绑定。TCP 监听器的子通道和 UDP 监听器在提交前都不读取数据；提交后 TCP 子通道仍先关闭自动读取，等 `OPEN_OK` 才启动访客读循环。`TcpVisitor`/`UdpAssociation` 只持有自己的绑定、所选会话和流引用，结束走幂等入口。

**端口组。** 同一 clientId 的 N 条连接对同一 `protocol:port` 注册时只创建一个 `PortBinding` 和监听器。首个会话创建并发布绑定，其余会话加入成员集合；REGISTER_OK 在成员全部就绪后返回。访客到达时，`PortBinding` 从成员中轮询选择未关闭、未排空且仍有 TCP/UDP 名额的会话，在该会话上建流并登记 `streamId → ServerFlow`。会话关闭或排空时退出成员集合；最后一名成员退出才关闭监听器和释放端口。这样任一非最后会话断开都不会影响端口继续服务，最后一个会话退出后客户端重连再重新创建端口组。绑定是否继续接收访客只看自身的 `published/closing` 和成员可用性，不依赖创建会话是否存活。

## 5. TCP 主路径

1. 服务端 accept 后停读访客，`TcpVisitor` 向会话申请 TCP 名额，创建双向流并发送 `OPEN`。
2. 客户端 `DispatchHandler` 校验 `OPEN`，`MuxPool` 占位，`TcpMux` 在业务线程池发起本地异步 connect。
3. connect 成功回到 EventLoop，安装两条 `Leg`；先在流上排入 `OPEN_OK`，再打开本地自动读取。
4. 服务端收到 `OPEN_OK` 后安装两条 `Leg`，开始读访客。
5. 每条 `Leg` 是独立手动读循环：先预留一个 16 KiB 批次和会话字节预算，目的通道可写才 `read()`；读完成归还剩余预留，写完成归还已用字节并重新检查。没有常规 pendingQueue，最多允许一个有界批次进入 Netty 写路径。
6. 每个方向收到 FIN 后，等本方向在途写完成，再对目的通道 `shutdownOutput`；两个方向都结束才释放 MUX 名额。

## 6. UDP 主路径

1. 服务端 UDP 监听器按 `(binding, visitor address)` 查关联；首包创建 `UdpAssociation`，申请名额、创建关联双向流、发送 UDP `OPEN`，保留首包并计入预算。
2. 客户端 `DispatchHandler` 创建 `UdpMux`，本地绑定 UDP socket，安装 DATAGRAM 路由，发送 `OPEN_OK`。
3. 服务端收到 `OPEN_OK` 后尝试发送保留首包一次。之后每个 UDP 载荷封装为 `8 字节 streamId + payload` 的 QUIC DATAGRAM。
4. 接收端按 streamId 查 `UdpMux`/`UdpAssociation`，写本地 UDP socket 或通过公网监听器回访客。
5. 提交 QUIC 或 UDP 写入前，同时检查关联和会话的在途包数、字节预算；不足即丢弃并计数。传输层明确拒收也丢弃；应用重试队列为 0。关联空闲、流关闭、会话结束时清路由、首包和本地 socket。

## 7. 责任链

`Invoker` 从 `ServiceLoader<FilterProvider>` 加载过滤器，按配置整数顺序排序，同序按名称排序；重名、未知名称、重复调用下游都是配置或运行错误。客户端 `CONNECT`/`REGISTER` 和服务端 `LISTEN`/`BIND` 经过链；认证和会话状态检查在核心处理器，过滤器不能绕过。已建立的流不经过过滤器。

## 8. 关闭与期限

- TCP：输入 EOF 允许半关闭；QUIC FIN 待本方向写完后关闭对应 TCP 输出；写失败/复位/超时终止对应访客和本地通道。
- 心跳：控制流空闲时发 `PING`，匹配 `PONG` 更新活跃时间；超过 `deadMillis` 关闭会话。
- 客户端停止：停止接入，TCP 活动流在 `drainMillis` 内排空，然后关闭会话并取消重连。
- 服务端停止：撤销路由并关闭监听器，允许 TCP 在期限内排空；UDP 和未就绪流立即结束。
- 时间轮回调只负责投递；EventLoop 再校验代次、对象身份和最新截止时间。
