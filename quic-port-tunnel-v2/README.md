# QUIC 端口隧道 v2（SDD 重构）

按 [QUIC 端口隧道重构设计](../docs/QUIC端口隧道重构设计.md) 从零实现的 Java 11 + Netty 4.2 QUIC 端口映射系统。公网服务器与内网客户端之间只有一条 QUIC 连接；访客使用原始 TCP/UDP 协议访问公网端口。

本目录是独立、可离线构建的 SDD 交付：先有需求、架构、线协议和任务规格，再有实现、测试和验收记录。

## 目录

```text
specs/
  requirements.md      R01–R08 可验收需求
  architecture.md      包边界、对象职责、并发所有权
  wire.md              port-tunnel/1 固定头、消息、样例
  tasks.md             T01–T08 实施与验收追踪
src/main/java/tunnel/quic/
  bootstrap/           Main、Settings、Runtime（EventLoop/业务池/时间轮）
  core/spi/            Invoker、Filter、FilterProvider
  protocol/            ControlMessage、Open、OpenResult、DatagramHeader、Codec
  transport/quic/      NettyClient、NettyServer、QuicChannelAdapter、Tls、DatagramSender
  client/session/      ClientSession、DispatchHandler
  client/mux/          MuxPool、Mux、TcpMux、UdpMux
  server/session/      ServerSession、SessionRegistry
  server/binding/      BindingRegistry、PortBinding
  server/forward/      ServerFlow、TcpVisitor、UdpAssociation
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
3. `scripts/e2e.py`（真实 QUIC 进程、TCP/UDP、注册回滚、重复登录、半关闭、40 MiB 双向背压、UDP 过载、断网重连）。

单独运行：

```powershell
python -B scripts/e2e.py
python -B scripts/benchmark.py --output evidence/loopback-benchmark.json
```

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
listen: 0.0.0.0:7443
bindAddress: 0.0.0.0
identityFile: ./identity.p12
clients:
  office:
    credentialFile: ./office.token
    protocols: [tcp, udp]
    ports: [18080, 1053]
```

客户端：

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

启动：

```sh
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main server config/server.yml
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main client config/client.yml
```

平台无关的 classpath 分隔符由启动脚本或 shell 处理；Windows 使用 `;`，Linux/macOS 使用 `:`。

## 首版边界

- 静态映射；REGISTER 一次携带整批映射，失败整批回滚。
- TCP 每个访客一条 QUIC 双向流；UDP 每个访客地址一条关联流，载荷走 DATAGRAM。
- 应用层 UDP 重试队列为 0：预算不足或 native 队列满时丢弃并计数。
- 每条流创建一个轻量 MUX，结束即释放；不实现 MUX 实例复用池。
- 不包含 HTTP Host/SNI 路由、动态映射刷新和管理界面。

## 验收

见 [evidence/verification.md](evidence/verification.md)。设计正文与线协议编号是唯一来源；实现中的类注释标注了对应需求编号。
