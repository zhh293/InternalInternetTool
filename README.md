# Java 内网穿透

Java 11 + Netty 实现的自部署内网穿透项目。公网服务器运行服务端并监听映射端口，内网客户端主动建立长连接，访客使用原始 TCP/UDP 协议访问公网端口，流量再转发到内网目标。

仓库目前保留三条实现线，按演进顺序排列：

| 目录 / 入口 | 定位 | 长连接传输 | 主要能力 |
|---|---|---|---|
| `src/main/java/dev/tunnel`、`pom.xml` | 0.4.1 稳定版 | TLS/TCP | 静态 TCP/UDP 映射、HTTP/HTTPS Host/SNI 路由、管理端、Prometheus 指标、动态映射、健康检查、带宽和配额 |
| `quic-port-tunnel/` | 首个独立 QUIC 重构 | QUIC/TLS | 静态 TCP/UDP、公钥固定、流量预算、验收记录 |
| `quic-port-tunnel-v2/` | 当前重构主线 | **QUIC/TLS 或 TCP/TLS，可配置切换** | 静态 TCP/UDP、多连接、统一会话/绑定/Mux 编排、40 MiB 双向背压、TCP/TLS 与 QUIC/TLS 双传输 |

选择建议：

- 需要 HTTP/HTTPS 路由、管理界面、动态映射等完整功能，使用根目录的 0.4.1。
- 新部署只做静态 TCP/UDP 映射，优先评估 `quic-port-tunnel-v2`。默认 QUIC/TLS；链路干净且追求高吞吐时可切换 `transport: tcp`。
- `quic-port-tunnel/` 保留为第一版 QUIC 实现和 SDD 过程记录；后续工作以 v2 为准。

## 架构概览

### 0.4.1

服务端和客户端之间有一条 TLS 控制连接和多条 TLS 工作连接。TCP、UDP、HTTP/HTTPS 流量都使用带 stream-id 的长度帧复用，不会为每个访客 TCP 连接重复建立 TLS 工作连接。控制连接负责登录、映射注册、心跳和会话状态；工作连接承载数据面。

### quic-port-tunnel-v2

v2 把“长连接”和“端口/流编排”拆开：

```text
访客 TCP/UDP
   -> PortBinding / 公网监听
   -> ServerSession -> MuxPool -> TunnelConnection
         QUIC: 双向流 + DATAGRAM
         TCP : 一条 TLS 连接 + 9 字节帧 Mux
   -> ClientSession -> MuxPool -> 本地 TCP/UDP 目标
```

统一抽象为 `TunnelChannel`、`TunnelConnection`、`TunnelClient`、`TunnelServer`，由 `TunnelTransports` 按 `Settings.Transport` 选择 QUIC 或 TCP 策略。两种传输共用 `ClientPool`、多 `ClientSession`、`DispatchHandler`、`MuxPool`、streamId→访客映射和全部绑定/流生命周期代码。

- `transport: quic`：TCP 每个访客一条 QUIC 双向流；UDP 每个访客地址一条关联流，载荷走 QUIC DATAGRAM。
- `transport: tcp`：所有逻辑流复用一条 TLS/TCP 连接，帧类型为 `OPEN/DATA/FIN/CLOSE/DATAGRAM`；控制流固定 streamId 0，客户端流号 0/4/8…，服务端 1/5/9…。
- 默认一条连接，可用 `connections` 配置多条；每条连接绑定独立 EventLoop 和 MuxPool，服务端按访客轮询选择会话。
- TCP 模式存在连接级背压和跨流队头阻塞；QUIC 模式为每条流提供独立流控。

## 构建

### 0.4.1：Maven

需要 JDK 11+ 和 Maven：

```sh
mvn package
```

产物为 `target/tunnel-0.4.1.jar`。`mvn test` 和 `mvn package` 会运行 TCP、功能和 mux 保活冒烟检查；跳过检查可用 `mvn -DskipTests package`。发布包和免安装运行时见[快速启动与发布](docs/快速启动与发布.md)。

### quic-port-tunnel-v2：独立离线构建

需要 JDK 11+；测试脚本还需要 Python 3 和 OpenSSL。依赖由 `quic-port-tunnel-v2/dependencies.json` 锁定，构建产物在 `build/`。

```powershell
cd quic-port-tunnel-v2
powershell -File scripts/build.ps1
powershell -File scripts/test.ps1
```

`test.ps1` 依次执行依赖哈希校验、`tunnel.quic.UnitTest` 和 `scripts/e2e.py`。e2e 覆盖真实进程、TCP/UDP、注册回滚、重复登录、半关闭、40 MiB 双向背压、UDP 过载、断网重连、多连接共享端口和优雅退出。默认跑 QUIC；设置 `TUNNEL_TRANSPORT=tcp` 可对 TCP/TLS 跑同一套用例。

## 快速开始

### 0.4.1

从 [服务端配置](config/server.properties.example) 和 [客户端配置](config/client.properties.example) 复制配置，修改地址、端口和路径。令牌文件内容应为双方一致的高熵字符串；`map.<名称>=<公网端口>,<内网地址>,<内网端口>` 可以写多条。

```sh
java -cp target/tunnel-0.4.1.jar dev.tunnel.Server server.properties
java -cp target/tunnel-0.4.1.jar dev.tunnel.Client client.properties
```

示例把 `server:22022` 映射到客户端的 `127.0.0.1:22`，访客使用 `ssh -p 22022 user@server`。UDP 使用 `udp.<名称>`，HTTP 使用 `http.<名称>` 并访问服务端 `httpPort`。管理 API 默认只绑定 `127.0.0.1:8088`；配置 `managementTokenFile` 后使用 `Authorization: Bearer <token>`。

### quic-port-tunnel-v2

先准备服务端身份，把公钥交给客户端；客户端固定公钥，不依赖 CA/域名：

```sh
cd quic-port-tunnel-v2
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=tunnel.example.com" -days 365 \
  -keyout key.pem -out cert.pem
openssl pkcs12 -export -name tunnel -inkey key.pem -in cert.pem \
  -out identity.p12 -passout pass:
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main \
  public-key identity.p12 server-public.pem
```

最小服务端配置：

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
  sessionsPerClient: 1
  ioThreads: 1
  maxDatagram: 1350
```

最小客户端配置：

```yaml
transport: quic
server:
  endpoint: tunnel.example.com:7443
  trustedPublicKeyFile: ./server-public.pem
  clientId: office
  credentialFile: ./office.token
  connections: 1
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
  tcpChunk: 16384
  maxDatagram: 1350
```

启动：

```sh
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main server config/server.yml
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main client config/client.yml
```

Windows classpath 使用 `;`，Linux/macOS 使用 `:`。完整配置、身份生成和字段说明见 [v2 README](quic-port-tunnel-v2/README.md)。

## 传输选择

| 传输 | 线协议 | 适用场景 | 代价 |
|---|---|---|---|
| `quic`（默认） | QUIC/TLS，流 + DATAGRAM | 高 RTT、丢包、需要独立流控和连接迁移基础 | 干净 WAN 链路上吞吐不一定优于 TCP；依赖 native quiche |
| `tcp` | TLS/TCP，内部 9 字节帧 Mux | 干净链路、现有 TCP 防火墙/负载均衡环境、追求稳定吞吐 | 一条连接承载所有流，存在跨流队头阻塞 |

两端 `transport` 必须一致。QUIC 的 `maxDatagram` 必须小于路径 MTU；WAN 默认 1350/1452，LAN/回环才考虑 8192/16384。`ioThreads > 1` 的多 UDP socket 模式依赖 Linux + JDK 17 的 `SO_REUSEPORT`。

## 性能与验收

已归档的对照结果（详见 [v2 验收记录](quic-port-tunnel-v2/evidence/verification.md) 和[评测归档](benchmarks/README.md)）：

- 腾讯云 2 vCPU 回环、调优后 QUIC：16 KiB `maxDatagram` + 2 连接 + 2 个服务端 EventLoop + 64 KiB `tcpChunk` 达到 628.2 Mbps / 1.608 核；旧版 0.4.1 TLS/TCP 为 605.1 Mbps / 1.716 核。该结果依赖大 MTU，只适用于回环/LAN。
- MTU 1500 + netem：干净链路、32 并发下旧版 TCP 仍快 1.3–2.5 倍；0.5–1% 丢包时 QUIC 快 2.5–3.2 倍。协议选择应看链路质量，而不是只看单次回环吞吐。
- v2 TCP/TLS 与旧版 0.4.1 的 Windows 本机回环对照（128 KiB 回显，每组 900 样本）：单连接 1/16/32 并发为 123.8 / 1227.3 / 1226.4 Mbps，旧版为 91.8 / 1144.3 / 1447.9 Mbps；`connections=2` 时 16/32 并发为 1416.5 / 1632.2 Mbps。原始数据见 [tcp-vs-legacy-local-final.json](quic-port-tunnel-v2/evidence/tcp-vs-legacy-local-final.json)。
- 跨公网、不同 RTT、丢包和 2 vCPU 远端条件下的 TCP/TLS 模式仍在继续验证；上述数字不是容量承诺。

v2 的 e2e 和单元测试均通过；`SO_REUSEPORT` 用例在 Windows/JDK 11 环境会 SKIP，需要 Linux + JDK 17。

## 数据面与资源边界

- TCP/UDP 数据面使用引用计数 `ByteBuf`、保留切片和 `CompositeByteBuf` 组合帧头与数据体，避免 `ByteBuf → byte[] → ByteBuf` 中间复制；TLS 加密仍会产生密文。
- QUIC 模式每条流独立流控；TCP 模式使用连接级 TCP 预算和写水位，预算不足时暂停读取，把背压传回对端。
- UDP 应用层重试队列为 0：预算不足或 native 队列满时丢弃并计数；空 UDP 数据报在 v2 中已覆盖。
- v2 的多连接模式每条连接独立拥塞窗口、流控窗口、TCP 预算和 TCP/UDP 配额；客户端总内存上界约为连接数乘以单连接预算。
- 0.4.1 的 HTTP 入口要求在 15 秒内收到完整请求头，头部上限 64 KiB；管理 API 的映射表单上限 64 KiB；UDP 每客户端最多保留 512 条逻辑流。

## 测试与基准

0.4.1：

```sh
mvn test
java -cp "target/test-classes;target/tunnel-0.4.1.jar" dev.tunnel.FeatureSmoke --limits
```

v2：

```sh
cd quic-port-tunnel-v2
powershell -File scripts/test.ps1

# 只跑 TCP/TLS 传输
TUNNEL_TRANSPORT=tcp python -B scripts/e2e.py

# 新旧版本同机回环对照
TUNNEL_TRANSPORT=tcp python -B scripts/benchmark.py \
  --output evidence/tcp-vs-legacy-local-final.json \
  --requests 300 --payload-kib 128 --concurrency 1 16 32 \
  --connections 1 2 --repeats 3
```

`benchmark.py` 和 `profile_remote.py` 的每个请求默认有 30 秒硬超时；超时计入 `errors` 后继续，避免丢包链路拖住整轮测试。

## 文档

| 主题 | 文档 |
|---|---|
| 0.4.1 架构、协议、管理 API 和资源边界 | [开发文档](开发文档.md) |
| 0.4.1 下载、初始化、启动和 Release | [快速启动与发布](docs/快速启动与发布.md) |
| QUIC/TCP v2 设计与需求原文 | [QUIC 端口隧道重构设计](docs/QUIC端口隧道重构设计.md) |
| v2 构建、配置、传输和首版边界 | [quic-port-tunnel-v2 README](quic-port-tunnel-v2/README.md) |
| v2 测试与性能验收 | [v2 验收记录](quic-port-tunnel-v2/evidence/verification.md) |
| 公网评测归档 | [评测归档索引](benchmarks/README.md) |
| 归档问题与复核 | [评测限制与归档复核](docs/评测限制与归档复核.md) |
