# QUIC 端口隧道 v2（SDD 重构）

按 [QUIC 端口隧道重构设计](../docs/QUIC端口隧道重构设计.md) 从零实现的 Java 11 + Netty 4.2 端口映射系统。公网服务器与内网客户端默认使用 QUIC/TLS 长连接，根配置 `transport: tcp` 可切换为 TCP/TLS：后者在一条 TLS 连接内用 9 字节帧 Mux 和多条逻辑流模拟 QUIC 流语义。两种模式共用 `ClientPool`、多 `ClientSession`、`DispatchHandler`、`MuxPool`、streamId→访客映射和全部绑定/流编排代码。默认一条连接，可用 `connections` 配置多条；每条连接绑定独立 EventLoop 和 MuxPool，服务端按访客轮询选择会话。访客使用原始 TCP/UDP 协议访问公网端口。

本目录是独立、可离线构建的 SDD 交付：先有需求、架构、线协议和任务规格，再有实现、测试和验收记录。

## 目录

```text
specs/
  requirements.md      R01–R10 可验收需求
  architecture.md      包边界、对象职责、并发所有权
  wire.md              port-tunnel/1 固定头、消息、样例
  panel.md             本地观测面板的 HTTP/SSE、快照模式与安全约束
  tasks.md             T01–T10 实施与验收追踪
src/main/java/tunnel/quic/
  bootstrap/           Main、Settings、Runtime（EventLoop/业务池/时间轮）
  core/spi/            Invoker、Filter、FilterProvider
  protocol/            ControlMessage、Open、OpenResult、DatagramHeader、Codec
  transport/           TunnelChannel、TunnelConnection、TunnelClient、TunnelServer、TunnelTransports 策略工厂
  transport/quic/      NettyClient、NettyServer、QuicChannelAdapter、Tls、DatagramSender
  transport/tcp/       TLS 监听/拨号、9 字节 Mux 帧、TcpTunnelChannel/Connection
  client/session/      ClientPool、ClientSession、DispatchHandler
  client/mux/          MuxPool、Mux、TcpMux、UdpMux
  server/session/      ServerSession、SessionRegistry
  server/binding/      BindingRegistry、PortBinding
  server/forward/      ServerFlow、TcpVisitor、UdpAssociation
  panel/               PanelServer、PanelSource、HTTP/SSE、快照采集
  launcher/            本地客户端/服务端启动面板、配置校验/生成、子进程管理
src/main/resources/panel/  离线静态页面（HTML/CSS/JS）
src/main/resources/launcher/ 启动面板静态页面（客户端与服务端共用）
config/                客户端/服务端示例
scripts/               构建、测试、e2e、压力、基准
evidence/              测试结果、基准原始数据、验收记录
```

## 构建与测试

需要 JDK 11+、Python 3（只用于测试脚本）和 OpenSSL（只用于测试临时身份）。

```powershell
powershell -File scripts/build.ps1
powershell -File scripts/test.ps1
```

`test.ps1` 依次执行：

1. 依赖哈希校验；
2. `tunnel.quic.UnitTest`（线协议夹具、拆帧/粘帧、非法帧、原始字节移交、DATAGRAM 头、SPI 顺序）；
3. `scripts/e2e.py`（真实进程、TCP/UDP、注册回滚、重复登录、半关闭、40 MiB 双向背压、UDP 过载、断网重连、4 连接共享端口组、创建者退出后剩余连接继续服务与端口释放、面板 HTTP/SSE 与脱敏）。默认跑 QUIC；设置 `TUNNEL_TRANSPORT=tcp` 可对 TCP/TLS 传输跑同一套用例（跳过 QUIC 专属的 ALPN/链路黑洞检查）。
4. `tunnel.quic.PanelTest`（面板配置、HTTP 状态码、ETag/304、gzip、SSE、脱敏，见 [panel.md](specs/panel.md)）。

单独运行：

```powershell
python -B scripts/e2e.py
python -B scripts/benchmark.py --output evidence/loopback-benchmark.json
```

`benchmark.py` 与 `profile_remote.py` 的每个请求默认有 30 s 硬超时，覆盖连接建立后的每一次 `send`/`recv`；可用 `--timeout` 调整。超时计入 `errors` 的 `timeout` 项并继续，避免丢包链路拖住整轮测试。

## 准备身份

服务端首次启动前生成持久 PKCS#12 身份，并把公钥交给客户端：

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=tunnel.example.com" -days 365 \
  -keyout key.pem -out cert.pem
openssl pkcs12 -export -name tunnel -inkey key.pem -in cert.pem \
  -out identity.p12 -passout pass:
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main public-key identity.p12 server-public.pem
```

客户端固定服务端公钥（不依赖 CA/域名），`trustedPublicKeyFile` 指向 `server-public.pem`。

## 配置

服务端：

```yaml
transport: quic          # quic（默认）或 tcp；两端必须一致
listen: 0.0.0.0:7443
bindAddress: 0.0.0.0
identityFile: ./identity.p12
clients:
  office:
    credentialFile: ./office.token
    protocols: [tcp, udp]
    ports: [18080, 1053]
limits:
  sessionsPerClient: 4   # 允许同一 clientId 的活动连接数，需与客户端 connections 对齐
  ioThreads: 1           # >1 时用 SO_REUSEPORT 每 EventLoop 一个 UDP socket（Linux + JDK 17）
  maxDatagram: 1350      # QUIC UDP 载荷上限；WAN 默认 1350，确认路径 MTU 后可 1452；LAN/回环可 8192/16384
panel:                   # 可选；整段缺省时不启动面板
  listen: 127.0.0.1:9090 # 默认回环；非回环监听必须配置 tokenFile
  # tokenFile: ./panel.token
  refreshMillis: 1000
```

客户端：

```yaml
transport: quic          # quic（默认）或 tcp；两端必须一致
server:
  endpoint: tunnel.example.com:7443
  trustedPublicKeyFile: ./server-public.pem
  clientId: office
  credentialFile: ./office.token
  connections: 4         # 默认 1；每条连接独立 EventLoop 和 MuxPool
mappings:
  - id: website
    protocol: tcp
    remotePort: 18080
    localAddress: 127.0.0.1:8080
  - id: dns
    protocol: udp
    remotePort: 1053
    localAddress: 127.0.0.1:5353
limits:
  tcpChunk: 16384        # 读写批次基数，最大 64 KiB
  maxDatagram: 1350      # 必须与服务端一致；WAN 默认 1350，大包需两端和路径 MTU 同时支持
panel:                   # 可选；与服务端同机时改用不同端口
  listen: 127.0.0.1:9091
  refreshMillis: 1000
```

启动：

```sh
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main server config/server.yml
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main client config/client.yml
```

平台无关的 classpath 分隔符由启动脚本或 shell 处理；Windows 使用 `;`，Linux/macOS 使用 `:`。

## 本地观测面板

配置 `panel.listen` 后，浏览器打开对应地址即可查看本进程的传输模式、映射/权限、
会话、端口绑定、累计流量与告警信号。面板只读，数据来自进程内公开快照：连接状态经各自
EventLoop 投递采集，HTTP/SSE 线程不直接读取数据面字段。

| 路由 | 内容 |
| --- | --- |
| `/`、`/app.js`、`/style.css` | classpath 内的离线单页，无外网依赖 |
| `/api/health` | `status`、`role`、`uptimeMillis` |
| `/api/snapshot` | 完整 JSON 快照（schema 见 [panel.md](specs/panel.md)） |
| `/api/events` | SSE；`hello` 后按 `refreshMillis` 推送快照 |

默认监听 `127.0.0.1:9090`，只接受 GET。监听非回环地址时必须配置 `tokenFile`，否则
启动失败；配置后用 `http://host:port/?token=<token>` 打开。快照不含凭据、token、
私钥或证书路径。客户端与服务端同机运行时请为两者配置不同端口。

## 本地客户端 / 服务端启动面板（Launcher）

不想手写 `client.yml` / `server.yml` 时，可先启动本地配置面板，在浏览器里填写配置并一键启动对应进程。

客户端启动器：

```powershell
powershell -File scripts/launcher.ps1
# 或指定面板配置
powershell -File scripts/launcher.ps1 config/launcher.example.yml
```

默认监听 `http://127.0.0.1:9090/`，工作目录 `./runtime/launcher`（可用 launcher 配置的
`listen`、`tokenFile`、`workDir` 修改；相对路径以配置文件所在目录为基准，非回环监听必须配置
`tokenFile`）。页面按 `Settings.Client` 列出全部客户端配置项并预填默认值：

- `transport`；`server.endpoint / trustedPublicKeyFile / clientId / credentialFile / connections`；
- `mappings[]`：`id / protocol / remotePort / localAddress`（至少 1 条）；
- `filters.log`；`limits` 全部字段；`panel.listen / tokenFile / refreshMillis`。

每项都有“必填/可选/启用时必填/非回环监听时必填”标记与范围提示；公钥、客户端凭据和面板令牌
可通过“导入文件”按钮读入并保存到工作目录。保存或启动前服务端会按 `Settings.Client` 再次校验，
通过后在工作目录生成 `client.yml` 并启动 `Main client client.yml` 子进程。

服务端启动器（`Main launcher-server [launcher.yml]`）：

```powershell
powershell -File scripts/server-launcher.ps1
# 或指定面板配置
powershell -File scripts/server-launcher.ps1 config/launcher-server.example.yml
```

默认监听 `http://127.0.0.1:9092/`，工作目录 `./runtime/server-launcher`。页面按
`Settings.Server` 列出 `transport`、`listen / bindAddress / identityFile`、`clients[]`
（`clientId`、凭据文件、授权协议、端口/范围）、`limits.*`、`filters.log`、`panel.*`，
支持导入 PKCS#12 身份文件、客户端凭据和面板令牌；校验通过后生成工作目录下的 `server.yml` 并启动
`Main server server.yml` 子进程。两个启动器共用同一套页面、令牌/Cookie 鉴权与 `/api/*` 接口，
均提供保存校验、一键启动、停止、实时日志和内置 Observatory 面板入口。

客户端与服务端仍需保持 `transport`、`maxDatagram`、`clientId`/凭据、授权端口以及
`sessionsPerClient` 与 `connections` 一致；服务端启动器中的客户端授权可直接按客户端启动器填写。

## 首版边界

- 静态映射；REGISTER 一次携带整批映射，失败整批回滚。
- `transport: quic` 时 TCP 每个访客一条 QUIC 双向流；UDP 每个访客地址一条关联流，载荷走 DATAGRAM。`transport: tcp` 时所有逻辑流复用一条 TLS/TCP 连接，帧类型为 OPEN/DATA/FIN/CLOSE/DATAGRAM；控制流固定 streamId 0，客户端流号 0/4/8…，服务端 1/5/9…，UDP 载荷走 DATAGRAM 帧。TCP 模式下连接级读暂停会把背压传回对端，因此存在跨流队头阻塞。
- 应用层 UDP 重试队列为 0：预算不足或 native 队列满时丢弃并计数。
- 每条流创建一个轻量 MUX，结束即释放；不实现 MUX 实例复用池。
- 多连接模式每条连接独立拥塞窗口、流控窗口、TCP 预算和 TCP/UDP 配额；客户端总内存上界约为连接数乘以单连接预算。服务端 `ioThreads > 1` 时通过 `SO_REUSEPORT` 让每个 EventLoop 各有一个同端口 UDP socket，连接按内核分发；JDK 11 不支持该选项，需 Linux + JDK 17。远端 2 vCPU 回环调优后，QUIC 16 KiB `maxDatagram` + 2 连接 + 2 个服务端 EventLoop + 64 KiB `tcpChunk` 达到 628.2 Mbps / 1.608 核（390.7 Mbps/核），旧版 0.4.1 对照为 605.1 Mbps / 1.716 核（352.6 Mbps/核），**仅在回环/LAN 大 MTU 下**基本持平并略优；同配置重复轮次约 540–628 Mbps，未调优的 1350 B 单连接为 256.4 Mbps / 1.451 核（176.7 Mbps/核）。主要收益来自减少逐包收发次数，逐包成本归因仍见验收 §4.8–§4.10。MTU 1500 + netem 的 WAN 复测（§4.11，见 [wan-comparison.md](evidence/wan-comparison.md)）显示：干净链路 32 并发下旧版 TCP 仍快 1.3–2.5 倍；0.5–1% 丢包下 QUIC 快 2.5–3.2 倍。公网跨机对照仍未执行。
- 不包含 HTTP Host/SNI 路由、动态映射刷新和管理界面。

## 验收

见 [evidence/verification.md](evidence/verification.md)。设计正文与线协议编号是唯一来源；实现中的类注释标注了对应需求编号。TCP/TLS 与旧版 0.4.1 的本机回环对照见验收 §4.12：单连接 16 并发基本持平，`connections=2` 时 16/32 并发吞吐和尾延迟均优于旧版；原始数据在 [tcp-vs-legacy-local-final.json](evidence/tcp-vs-legacy-local-final.json)。
