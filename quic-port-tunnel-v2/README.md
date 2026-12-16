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

## 启动流程总览

最小可用流程如下（以下命令均在项目根目录 `quic-port-tunnel-v2/` 执行）：

1. **构建**：执行 `powershell -File scripts/build.ps1`，生成 `build/classes` 并确认 `lib/` 依赖存在。
2. **准备服务端身份**：生成 `identity.p12`（只留在服务端），并导出 `server-public.pem` 交给客户端。
3. **准备配置与凭据**：复制 `config/server.example.yml` 为 `config/server.yml`，复制
   `config/client.example.yml` 为 `config/client.yml`；按下面的说明修改地址、端口、文件路径和
   `clientId`。客户端与服务端使用同一 `clientId` 与同一份凭据内容。
4. **先启动服务端**：日志输出 `server=LISTENING` 表示隧道监听和访客端口绑定已就绪。
   服务端进程运行时会持续占用控制台，停止用 `Ctrl+C`。
5. **再启动客户端**：客户端连接服务端并按 `mappings` 注册映射；日志出现连接/注册成功后，
   即可通过公网服务端的 `remotePort` 访问内网 `localAddress`。
6. **可选面板**：直接编辑 YAML 启动时，按 `panel.listen` 打开只读观测面板；或使用下文的
   Launcher 在浏览器中编辑配置、导入文件并一键启停进程。

不想手写 YAML 时可直接跳到[本地客户端 / 服务端启动面板（Launcher）](#本地客户端--服务端启动面板launcher)。

## 准备身份与凭据

### 服务端身份文件

服务端首次启动前生成持久 PKCS#12 身份，并把公钥交给客户端：

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=tunnel.example.com" -days 365 \
  -keyout key.pem -out cert.pem
openssl pkcs12 -export -name tunnel -inkey key.pem -in cert.pem \
  -out identity.p12 -passout pass:
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main public-key identity.p12 server-public.pem
```

- `identity.p12` 是服务端私钥身份，放在服务端并由 `server.yml` 的 `identityFile` 指向；
  不要发给客户端或提交到版本库。
- `server-public.pem` 是服务端公钥，复制到客户端并由 `client.yml` 的
  `server.trustedPublicKeyFile` 指向。客户端固定服务端公钥（不依赖 CA/域名）。
- `public-key` 子命令只写新文件，目标文件已存在时会报错；重新导出前先删除旧文件。
- Linux/macOS 下把命令中的 classpath 分隔符 `;` 换成 `:`。

### 客户端凭据

服务端 `clients.<clientId>.credentialFile` 与客户端 `server.credentialFile` 指向纯文本凭据文件，
文件内容就是一段令牌（去除首尾空白后非空，长度不超过 4096）。可以在项目根目录生成并复制：

```sh
mkdir -p secrets
openssl rand -hex 24 > secrets/office.token
```

将同一份 `office.token` 分别放到服务端和客户端，并保证两端配置中的路径都能找到它。
`clientId` 允许的字符由服务端 `clients` 的键决定（如 `office`），客户端与服务端必须一致。

## 配置与启动（命令行方式）

### 服务端配置 `server.yml`

```yaml
transport: quic          # quic（默认）或 tcp；两端必须一致
listen: 0.0.0.0:7443     # 隧道控制监听地址：QUIC 为 UDP，transport: tcp 时为 TCP
bindAddress: 0.0.0.0     # 公网访客端口绑定地址
identityFile: ./identity.p12
clients:
  office:                # clientId，可配置多个客户端
    credentialFile: ./office.token
    protocols: [tcp, udp] # 该 clientId 允许注册的映射协议
    ports: [18080, 1053]  # 允许的远端端口，可写单端口或范围如 "18080-18090"
limits:
  sessionsPerClient: 4   # 允许同一 clientId 的活动连接数，需与客户端 connections 对齐
  ioThreads: 1           # >1 时用 SO_REUSEPORT 每 EventLoop 一个 UDP socket（Linux + JDK 17）
  maxDatagram: 1350      # QUIC UDP 载荷上限；WAN 默认 1350，确认路径 MTU 后可 1452；LAN/回环可 8192/16384
filters:
  log: 10                # 可选；值为整数顺序号
panel:                   # 可选；整段缺省时不启动面板
  listen: 127.0.0.1:9090 # 默认回环；非回环监听必须配置 tokenFile
  # tokenFile: ./panel.token
  refreshMillis: 1000
```

### 客户端配置 `client.yml`

```yaml
transport: quic          # quic（默认）或 tcp；两端必须一致
server:
  endpoint: tunnel.example.com:7443  # 公网可访问的服务端 listen 地址
  trustedPublicKeyFile: ./server-public.pem
  clientId: office
  credentialFile: ./office.token
  connections: 4         # 默认 1；每条连接独立 EventLoop 和 MuxPool，需 <= 服务端 sessionsPerClient
mappings:
  - id: website          # 映射标识，客户端内唯一
    protocol: tcp
    remotePort: 18080    # 服务端公网端口，必须在服务端授权协议和端口范围内
    localAddress: 127.0.0.1:8080  # 内网目标地址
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

完整示例见 `config/server.example.yml` 与 `config/client.example.yml`；Launcher 页面的校验规则
与默认值由 `ServerConfigDraft` / `ClientConfigDraft` 提供，字段范围和默认值也可在页面提示中查看。

### 如何传入配置文件

直接运行 `Main` 时必须把模式与 YAML 路径作为两个位置参数传入，不支持额外的覆盖参数或环境变量：

```sh
# Windows（在项目根目录执行）
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main server config/server.yml
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main client config/client.yml

# Linux / macOS
java -cp "lib/*:build/classes" tunnel.quic.bootstrap.Main server config/server.yml
java -cp "lib/*:build/classes" tunnel.quic.bootstrap.Main client config/client.yml
```

- 子命令格式固定为：
  - `Main server <server.yml>`：启动服务端；
  - `Main client <client.yml>`：启动客户端；
  - `Main launcher [launcher.yml]`：启动客户端 Launcher；
  - `Main launcher-server [launcher.yml]`：启动服务端 Launcher；
  - `Main public-key <identity.p12> <public.pem>`：导出公钥。
- 命令行中的 YAML 路径相对于**当前 shell 工作目录**解析；相对 classpath `build/classes`、`lib/*`
  同样依赖当前目录，因此建议在项目根目录运行，或自行改用绝对路径。
- YAML 内部的相对文件路径（`identityFile`、`credentialFile`、`trustedPublicKeyFile`、面板
  `tokenFile`）相对于**该 YAML 文件所在目录**解析，不是相对于当前 shell 目录。把配置文件移动到
  其他目录时，记得同步调整这些相对路径或改成绝对路径。
- 配置只在进程启动时读取一次。直接编辑 YAML 后必须停止并重新启动对应进程才会生效；不支持热重载。
- 服务端成功监听后会打印 `server=LISTENING`；客户端与控制台会按过滤配置打印连接/注册日志。
  停止进程用 `Ctrl+C`，服务端在退出时会先尝试排空现有会话。

### 修改配置：常见操作与对齐规则

无论直接改 YAML 还是在 Launcher 中修改，下面这些约束都需要满足：

1. **切换传输方式**：服务端与客户端同时把 `transport` 改为 `quic` 或 `tcp`。使用 QUIC 时防火墙和
   安全组需放行服务端 `listen` 端口的 **UDP**；使用 `transport: tcp` 时放行同一端口的 **TCP**。
   `bindAddress`/访客端口还需要放行对应 TCP/UDP 入站流量。
2. **新增/修改映射**：
   - 在客户端 `mappings` 中增加条目（`id` 不能重复，至少配置 1 条，数量不超过 `limits.mappings`，默认 128）；
   - 在服务端对应 `clients.<clientId>` 的 `protocols` 中包含该协议，且 `ports` 包含该
     `remotePort`（支持 `"18080-18090"` 范围）；
   - 修改 `remotePort` 时同步更新服务端授权端口；修改 `localAddress` 只影响客户端本地目标。
3. **新增客户端**：在服务端 `clients` 下增加一个 `clientId` 条目并准备独立的
   `credentialFile`、授权协议/端口；客户端 `server.clientId` 与 `credentialFile` 改成对应值。
4. **多连接对齐**：客户端 `server.connections`（1–32，默认 1）不能超过服务端
   `limits.sessionsPerClient`（1–64，默认 1）；需要 4 条连接时服务端也要设置
   `sessionsPerClient: 4`。
5. **MTU 对齐**：QUIC 模式下两端 `limits.maxDatagram` 必须一致（1200–65527，默认 1350）。
   公网/WAN 保持 1350 或确认路径 MTU 后使用 1452；回环/LAN 才考虑 8192/16384。过大会导致 IP 分片。
6. **面板配置**：
   - `panel` 整段省略表示不启动观测面板；`panel.listen` 默认 `127.0.0.1:9090`；
   - 监听非回环地址（如 `0.0.0.0:9090`）时必须配置 `panel.tokenFile`，文件内为非空令牌，
     访问时使用 `http://host:port/?token=<token>`；`refreshMillis` 范围 250–60000；
   - 客户端与服务端运行在同一台机器时，必须为两者的 `panel.listen` 配置不同端口，否则后启动者报端口占用。
7. **其他限制**：`filters.log` 的值必须是整数；`heartbeatMillis` 与 `deadMillis` 需满足
   `deadMillis > heartbeatMillis`（默认 2000 / 8000）；服务端 `ioThreads > 1` 依赖
   `SO_REUSEPORT`，仅支持 Linux + JDK 17，其他环境保持默认 `1`。
8. **进程权限/网络**：`server.yml` 中的 `listen`、`bindAddress` 是服务端监听/绑定地址，不是客户端
   可直达的内网地址；客户端 `server.endpoint` 必须填公网能访问到服务端的 `IP或域名:端口`。

### 启动方式对比

| 方式 | 命令 | 配置文件来源 | 适合场景 |
| --- | --- | --- | --- |
| 一键部署管理台（推荐） | `scripts/oneclick.ps1 [ops.yml]` | 同一页面维护 SSH + 服务端/客户端配置，保存生成 `client.yml`/`server.yml` 并上传远端 | 日常一键部署、同时启停远端服务端和本机客户端、管理映射（不启动观测面板） |
| 直接命令行 | `Main server config/server.yml` / `Main client config/client.yml` | 手动复制示例后编辑，路径作为参数传入 | 服务器常驻部署、脚本/服务管理器托管、需要明确控制每个参数 |
| 客户端 Launcher | `scripts/launcher.ps1 [launcher.yml]` | 浏览器表单保存到工作目录并生成 `client.yml` | 本地调试、导入公钥/凭据文件、图形化编辑与启停 |
| 服务端 Launcher | `scripts/server-launcher.ps1 [launcher.yml]` | 浏览器表单保存到工作目录并生成 `server.yml` | 本机管理服务端配置、导入身份/凭据、一键启停 |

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

不想手写 `client.yml` / `server.yml` 时，可先启动本地配置面板，在浏览器里填写配置、导入文件并一键启动对应进程。
Launcher 只负责管理本机的配置草稿与对应的 `Main client`/`Main server` 子进程，不替代服务端本身的隧道监听，
也不实现热重载。

### 启动客户端 Launcher

```powershell
# 不传 launcher 配置：监听 127.0.0.1:9090，工作目录为当前目录下的 runtime/launcher
powershell -File scripts/launcher.ps1

# 传入 launcher 配置
powershell -File scripts/launcher.ps1 config/launcher.example.yml
```

等价 Java 命令（在项目根目录执行，`launcher` 后的 YAML 可省略）：

```sh
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main launcher [launcher.yml]
```

`launcher.ps1` 会先执行 `scripts/build.ps1` 编译，再切到项目根目录启动。相对的 YAML 参数路径以
项目根目录为基准。`launcher.yml` 可配置：

```yaml
listen: 127.0.0.1:9090   # Launcher 页面监听地址；默认 127.0.0.1:9090
# tokenFile: ./panel.token  # 非回环监听时必填，相对本配置文件所在目录
workDir: ../runtime/launcher # 配置草稿、生成的 client.yml 与日志目录
```

默认监听 `http://127.0.0.1:9090/`，工作目录 `./runtime/launcher`（不传配置文件时相对当前目录；
传入配置文件时，未写 `workDir` 则默认 `../runtime/launcher`，相对该配置文件所在目录）。
其中 `tokenFile`、`workDir` 的相对路径都以配置文件所在目录为基准解析；非回环监听必须配置
`tokenFile`，此时页面地址需要带令牌访问：`http://host:port/?token=<token>`（首次访问后使用 Cookie）。

### 启动服务端 Launcher

```powershell
# 不传 launcher 配置：监听 127.0.0.1:9092，工作目录为当前目录下的 runtime/server-launcher
powershell -File scripts/server-launcher.ps1

# 传入 launcher 配置
powershell -File scripts/server-launcher.ps1 config/launcher-server.example.yml
```

等价 Java 命令：

```sh
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main launcher-server [launcher.yml]
```

`config/launcher-server.example.yml` 结构相同：

```yaml
listen: 127.0.0.1:9092   # 默认 127.0.0.1:9092
# tokenFile: ./launcher.token  # 非回环监听时必填
workDir: ../runtime/server-launcher
```

默认监听 `http://127.0.0.1:9092/`，工作目录 `./runtime/server-launcher`（传入配置文件且省略
`workDir` 时默认 `../runtime/server-launcher`，相对配置文件所在目录）。两个 Launcher 的页面端口
互不冲突，可在同一台机器同时启动；它们各自生成的隧道 `panel.listen` 默认分别是客户端 `9091`、
服务端 `9090`，也可在页面中修改。

### 如何在页面中修改配置、导入文件并启动

两个 Launcher 共用同一套页面、令牌/Cookie 鉴权、`/api/*` 接口和以下操作流程：

1. **打开页面**：按上面的监听地址打开浏览器。若配置了 `tokenFile`，使用
   `http://host:port/?token=<token>` 首次登录。页面顶部的角色与标题会区分客户端/服务端 Launcher。
2. **填写或修改配置**：
   - 客户端页面列出 `transport`；`server.endpoint / trustedPublicKeyFile / clientId / credentialFile / connections`；
     `mappings[]`（`id / protocol / remotePort / localAddress`，至少 1 条）；`filters.log`；`limits.*`；
     `panel.listen / tokenFile / refreshMillis`。
   - 服务端页面列出 `transport`、`listen / bindAddress / identityFile`；`clients[]`
     （每行包含 `clientId`、凭据文件、授权 `protocols`、授权 `ports` 单端口/范围）；`limits.*`；
     `filters.log`；`panel.*`。
   - 每项都带有“必填/可选/启用时必填/非回环监听时必填”标记与取值范围提示，默认值已预填。
3. **导入敏感文件**（可选，推荐在页面内完成，避免手填路径）：
   - 客户端：`trustedPublicKeyFile` 导入 PEM 公钥（保存为工作目录下 `server-public.pem`）；
     `credentialFile` 导入凭据（保存为 `client.token`）；`panel.tokenFile` 导入面板令牌
     （保存为 `panel.token`）。
   - 服务端：`identityFile` 导入 PKCS#12 身份文件（保存为 `identity.p12`，页面上传前会做 base64
     编码，服务端按 PKCS#12 解析校验）；`clients[]` 的凭据按对应 `clientId` 保存为
     `<clientId>.token`（如 `office.token`）；`panel.tokenFile` 保存为 `panel.token`。
   - 导入后表单中的相对路径会指向工作目录下的这些文件（如 `./office.token`）。
4. **保存**：点击保存后，服务端按 `Settings.Client`/`Settings.Server` 校验全部字段与导入文件，
   校验通过则：
   - 把表单草稿写入工作目录的 `launcher.config.json`（服务端为 `server-launcher.config.json`）；
   - 生成可直接由命令行使用的 `client.yml`（服务端为 `server.yml`）。
   若校验失败，页面会列出具体字段错误，此时不会写出有效配置。
5. **启动/停止**：点击“启动”会先再次保存校验，然后以工作目录为基准启动
   `Main client client.yml` 或 `Main server server.yml` 子进程；页面显示运行状态、PID、日志
   （`client.log` / `server.log`）以及内置 Observatory 面板链接。点击“停止”结束对应子进程。
6. **修改后的生效方式**：Launcher 不会热重载。修改表单后先保存；如果子进程正在运行，需要先点击
   “停止”再点击“启动”，新的 `client.yml`/`server.yml` 才会生效。也可以直接手动编辑工作目录下的
   `client.yml`/`server.yml` 后用命令行启动，但 Launcher 下次保存会覆盖该生成文件；不走 Launcher
   时，建议直接使用自己的独立 YAML 路径运行 `Main server`/`Main client`。
7. **直接使用生成的 YAML**：Launcher 保存后生成的 `runtime/launcher/client.yml` 与
   `runtime/server-launcher/server.yml` 同样可以用
   `Main client runtime/launcher/client.yml` / `Main server runtime/server-launcher/server.yml` 启动。
   注意生成文件里的相对文件路径基于工作目录解析（工作目录通常包含 `identity.p12`、`*.token` 等导入文件）。

### 两端对齐与常见问题

- 客户端与服务端仍需保持 `transport`、`maxDatagram`、`clientId`/凭据、授权协议与端口以及
  `sessionsPerClient` 与 `connections` 一致；服务端启动器中的 `clients` 授权可直接按客户端启动器
  填写（客户端 `mappings` 的 `remotePort` 必须落在对应客户端的 `protocols` 和 `ports` 内）。
- 服务端 `clients[]` 至少保留 1 个客户端条目；客户端 `mappings` 至少保留 1 条；删除到空列表会在
  保存校验时被拒绝。
- Launcher 页面监听的 `listen` 与 Launcher 生成的隧道观测面板 `panel.listen` 是两套独立监听：
  同一台机器上同时运行客户端 Launcher、服务端 Launcher、客户端观测面板、服务端观测面板时，
  四个端口都要不同（默认分别为 `9090`、`9092`、`9091`、`9090`，如发生冲突请修改页面中的
  `panel.listen`）。
- 非回环监听缺少 `tokenFile`、凭据/公钥/身份内容不合法、端口超出 1–65535 或格式错误，会导致
  保存/启动校验失败并在页面或日志中给出错误；客户端映射的协议/端口如果不在服务端
  `clients.<clientId>` 的授权范围内，则会在运行时注册阶段被服务端拒绝并记录日志，需要两端对齐。
- 直接命令行启动失败时，优先检查：YAML 路径是否正确、YAML 内相对路径是否基于配置文件目录、
  凭据内容两端是否一致、服务端是否已监听、防火墙/安全组是否放行 `listen` 端口以及访客端口。

## 一键部署与本机管理台（ops）

日常使用推荐使用 `ops` 模式：在一个本机页面里同时维护 SSH、客户端配置、服务端配置和映射，点一次按钮
完成“上传程序与配置 → 重启远端服务端 → 启动本机客户端”，不需要手工 SSH / scp / nano。
本模式**不会启动客户端和服务端观测面板**，生成的 `client.yml`、`server.yml` 都不包含 `panel` 段。

### 启动管理台

最简单的方式：直接双击项目根目录的 **`启动管理台.bat`**。脚本会在需要时自动构建，然后启动管理台并自动
打开默认浏览器访问页面（若管理台已在运行，则只重新打开页面）；保持弹出的窗口开启即可，按 `Ctrl+C` 或关闭该
窗口即停止管理台。也可以把自定义 `ops.yml` 拖到 `启动管理台.bat` 上以使用指定配置。

命令行方式：

```powershell
powershell -File scripts/oneclick.ps1
# 或指定管理台配置
powershell -File scripts/oneclick.ps1 config/ops.example.yml
```

等价 Java 命令：

```sh
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main ops [ops.yml]
```

默认监听 `http://127.0.0.1:9094/`，工作目录为 `runtime/ops`。`ops.yml` 仅控制管理台本身：

```yaml
listen: 127.0.0.1:9094
# tokenFile: ./ops.token   # 非回环监听必填
workDir: ../runtime/ops
```

脚本会先执行构建再切到项目根目录启动。本机需要可在命令行使用 OpenSSH 的 `ssh` 和 `scp`，并能用私钥免密
登录目标服务器；远程 Linux 需要 Java（`JAVA_BIN` 默认 `java`）。

### 页面使用步骤

1. 打开 `http://127.0.0.1:9094/`。
2. 在 **SSH 远程部署** 中填写：
   - 远程服务器地址、SSH 端口（默认 22）、SSH 用户（默认 `root`）；
   - SSH 私钥文件：可点“导入文件”选择私钥（保存为工作目录 `ssh-key.pem`），也可直接填绝对路径；
   - 远程部署目录：例如当前远端部署目录 `/root/terraria-tunnel`；
   - 远端 Java 参数（默认 `-Xmx128m -Dfile.encoding=UTF-8`）。
3. 在 **服务端** 区域填写服务端监听、客户端授权等；`identityFile`（默认 `./identity.p12`）**无需手工导入**：
   保存/启动时如果本地不存在，会先尝试通过 SSH 从远端 `<remoteDir>/config/` 获取已有身份文件；远端也没有时
   自动用 JDK `keytool` 生成新的 PKCS#12 身份并自动导出客户端公钥 `server-public.pem`（客户端配置自动固定该公钥）。
4. 在 **客户端** 区域填写 `endpoint`（远端公网地址和端口）、`clientId`、连接数以及 `mappings`；
   客户端凭据（默认 `./client.token`）与服务端对应 `clients.<clientId>.credentialFile` **无需手工导入**：
   本地缺失时优先从远端已有文件获取，获取不到会自动生成随机令牌并同步写入客户端与服务端凭据文件；若一侧已有文件，
   会自动复制到另一侧对齐。只有希望替换已有身份/令牌时才需要点击“导入文件”。
5. 点击“保存并校验”：页面会把两端配置分别校验并检查对齐关系（`transport`、`maxDatagram`、`clientId` 与凭据内容、
   映射协议/端口是否在服务端授权内、`connections` 是否超过 `sessionsPerClient`），校验通过后在
   `runtime/ops` 生成 `client.yml` 和 `server.yml`。
6. 点击“一键部署并启动”，管理台会自动：
   - 通过 SSH 在远端创建目录并上传 `build/classes`、`lib`、`server.yml`、`identity.p12`、凭据文件与 `tunnelctl.sh`；
   - 在远端执行 `tunnelctl.sh restart`（`nohup java ... Main server config/server.yml`，PID 写入 `server.pid`，
     日志写入 `server.log`），等待日志出现 `server=LISTENING`；
   - 启动本机客户端进程 `Main client client.yml`（工作目录 `runtime/ops`，日志 `client.log`）。
7. 右侧显示本机客户端与远端服务端状态和合并日志。以后修改映射、授权端口、连接数等服务端/客户端配置后，
   再点击“保存并校验”→“一键部署并启动”即可自动覆盖远端配置并重启两端；“停止全部”会停止本机客户端并执行
   远端 `tunnelctl.sh stop`。

### 部署到远端的文件布局

以 `remoteDir=/root/terraria-tunnel` 为例：

```text
/root/terraria-tunnel/
  build/classes/           上传的程序类
  lib/                     上传的依赖
  config/server.yml       管理台生成的 server.yml（无 panel 段）
  config/identity.p12     服务端身份
  config/client.token     客户端凭据（文件名以配置为准）
  config/...              其他客户端凭据
  tunnelctl.sh            远端启停脚本
  server.pid / server.log 远端进程 PID 与日志
```

对应的服务端 YAML 内相对路径（`identityFile`、`credentialFile`）必须位于 `runtime/ops` 工作目录内并使用
相对路径；管理台会自动在 `runtime/ops` 内获取/生成这些文件，无需手工准备。SSH 私钥仍只保存在本机：可导入一次
保存为 `ssh-key.pem`、填写本机绝对路径，或留空让管理台自动尝试 `~/.ssh/id_ed25519`、`~/.ssh/id_rsa`、
`~/.ssh/id_ecdsa`。管理台本身的工作目录草稿与生成配置保存在 `runtime/ops/`（可整个保留，下次打开页面继续使用）。
观测面板如有需要，仍可使用前面的 `launcher` / `launcher-server` 方式手工开启；`ops` 模式默认不启用。

## 部署案例：本机 Windows 客户端 + 远程 Linux 服务端（本机实际配置）

下面按本机当前实际部署整理完整操作步骤。该案例使用 `transport: tcp`：
本机 Windows 运行客户端，把公网 `212.64.14.155:9200` 映射到本机 `127.0.0.1:9090` 上的业务服务；
远程 Linux 服务器运行服务端，控制监听 `0.0.0.0:7443`。

> 安全提示：`zhh2.pem`、`config/identity.p12`、`*.token` 都是敏感文件，本案例只记录路径和操作命令，
> 不要在终端或文档中输出它们的实际内容，也不要提交到版本库（本目录的 `runtime/`、`build/` 已在
> `.gitignore` 中忽略）。

### 拓扑与当前参数

| 项目 | 远程服务端 | 本机客户端 |
| --- | --- | --- |
| 主机 | `root@212.64.14.155`（Linux，JDK 17） | 本机 Windows（JDK 11+） |
| 工作目录 | `/root/terraria-tunnel` | `E:\内网穿透基础设施\quic-port-tunnel-v2` |
| 配置文件 | `config/server.yml` | `runtime/launcher/client.yml` |
| 传输方式 | `tcp` | `tcp` |
| 监听/连接地址 | `listen: 0.0.0.0:7443` | `server.endpoint: 212.64.14.155:7443` |
| 客户端身份 | `clients.zhh`，凭据 `config/zhh.token` | `clientId: zhh`，凭据 `runtime/launcher/client.token` |
| 映射 | `zhh` 授权 `tcp` 端口 `[9090, 9200]` | `website`: `tcp`，`9200` → `127.0.0.1:9090` |
| 连接数 | `limits.sessionsPerClient: 1` | `server.connections: 1` |
| 观测面板 | `panel.listen: 0.0.0.0:7777`，`tokenFile: ./panel.token` | `panel.listen: 127.0.0.1:9091` |
| SSH 私钥 | 本机 `../zhh2.pem`（即 `E:\内网穿透基础设施\zhh2.pem`） | 同左 |
| 运行方式 | `java -Xmx128m -Dfile.encoding=UTF-8 -cp 'build/classes:lib/*' tunnel.quic.bootstrap.Main server config/server.yml` | `Main client runtime/launcher/client.yml`（或客户端 Launcher） |

### 第 1 步：登录远程服务器

在项目根目录用 SSH 私钥登录服务端：

```powershell
cd E:\内网穿透基础设施\quic-port-tunnel-v2
ssh -i ..\zhh2.pem root@212.64.14.155
```

Git Bash 中对应命令：

```sh
cd /e/内网穿透基础设施/quic-port-tunnel-v2
ssh -i ../zhh2.pem root@212.64.14.155
```

登录后先确认远程运行目录和程序文件存在：

```sh
cd /root/terraria-tunnel
ls -la config build lib
```

### 第 2 步：首次部署或更新程序文件

首次部署需要在远程创建目录。本机先构建，再把 `build/classes` 和 `lib` 上传到远程：

```powershell
# 在本机项目根目录
powershell -File scripts\build.ps1

ssh -i ..\zhh2.pem root@212.64.14.155 "mkdir -p /root/terraria-tunnel/{config,build,lib}"
scp -i ..\zhh2.pem -r build\classes root@212.64.14.155:/root/terraria-tunnel/build/
scp -i ..\zhh2.pem -r lib root@212.64.14.155:/root/terraria-tunnel/
```

只更新代码时，重复上传 `build\classes` 即可；传输协议相关依赖变化时同时更新 `lib`。不要把本地的
`config/` 整个覆盖到远程，以免覆盖远程 `server.yml` 和 `*.token`、`identity.p12`、`panel.token`。

### 第 3 步：准备服务端身份与凭据

服务端身份已存在于 `/root/terraria-tunnel/config/identity.p12`，客户端使用的公钥已存在于本机
`runtime/launcher/server-public.pem`。如果是全新部署或需要轮换身份，可按下面步骤重新生成：

```sh
# 在本机项目根目录生成 PKCS#12 身份和公钥（Git Bash / OpenSSL）
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=tunnel" -days 365 -keyout key.pem -out cert.pem
openssl pkcs12 -export -name tunnel -inkey key.pem -in cert.pem \
  -out identity.p12 -passout pass:
java -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main public-key identity.p12 server-public.pem
```

把新身份放到远程，并把公钥放到本机客户端工作目录：

```powershell
scp -i ..\zhh2.pem identity.p12 root@212.64.14.155:/root/terraria-tunnel/config/identity.p12
Copy-Item -Force server-public.pem runtime\launcher\server-public.pem
```

轮换身份后必须同步更新客户端 `server-public.pem`，否则客户端无法通过服务端公钥校验；旧身份文件
不要保留在客户端。

凭据文件位于远程 `/root/terraria-tunnel/config/`：`zhh.token`（客户端 `zhh`）、`terraria.token`
（客户端 `terraria`）、`panel.token`（服务端面板）。已有部署保留现有文件即可；首次部署可在远程生成：

```sh
cd /root/terraria-tunnel/config
openssl rand -hex 24 > zhh.token
openssl rand -hex 24 > terraria.token
openssl rand -hex 24 > panel.token
chmod 600 zhh.token terraria.token panel.token identity.p12
```

把客户端 `zhh` 的凭据同步到本机（覆盖前确认本机旧客户端已停止；不要把内容打印出来）：

```powershell
scp -i ..\zhh2.pem root@212.64.14.155:/root/terraria-tunnel/config/zhh.token runtime\launcher\client.token
```

如果是从本机生成的 `server-public.pem`，也可以用远程已有的 `identity.p12` 随时重新导出公钥：

```sh
# 在远程 /root/terraria-tunnel 执行
java -cp 'build/classes:lib/*' tunnel.quic.bootstrap.Main public-key config/identity.p12 config/server-public.pem
# 然后在本机拉取到客户端工作目录
# scp -i ..\zhh2.pem root@212.64.14.155:/root/terraria-tunnel/config/server-public.pem runtime\launcher\server-public.pem
```

### 第 4 步：编写远程服务端配置

远程 `/root/terraria-tunnel/config/server.yml` 当前内容如下（其中的相对文件路径都以 `config/` 目录为基准）：

```sh
cat > /root/terraria-tunnel/config/server.yml <<'EOF'
transport: tcp
listen: 0.0.0.0:7443
bindAddress: 0.0.0.0
identityFile: ./identity.p12
clients:
  zhh:
    credentialFile: ./zhh.token
    protocols: [tcp]
    ports: [9090, 9200]
  terraria:
    credentialFile: ./terraria.token
    protocols: [tcp]
    ports: [7777]
limits:
  sessionsPerClient: 1
  maxClients: 8
panel:
  listen: 0.0.0.0:7777
  tokenFile: ./panel.token
  refreshMillis: 1000
EOF
chmod 600 /root/terraria-tunnel/config/server.yml
```

说明：

- 服务端与客户端都必须使用 `transport: tcp`；如果改成 `quic`，两端要同时改。
- 远程安全组/防火墙需要放行 **TCP 7443**（隧道控制连接）和 **TCP 9200**（公网发布端口）；
  当前面板监听 `0.0.0.0:7777`，还需要放行 TCP 7777（建议只对你的管理 IP 开放）。
- **端口冲突提醒**：当前 `panel.listen` 占用 `7777`，而 `clients.terraria` 授权端口也包含 `7777`。
  如果以后要启用 `terraria` 客户端映射到公网 `7777`，必须先把服务端 `panel.listen` 改为其他端口
  （例如 `127.0.0.1:9095` 或 `0.0.0.0:9095`）并重启服务端，否则访客端口绑定 `7777` 会与面板冲突。
- 如果要通过公网直接访问服务端面板，使用 `http://212.64.14.155:7777/?token=<panel.token>`；
  也可以 SSH 端口转发后只在本机访问：
  `ssh -i ..\zhh2.pem -L 17777:127.0.0.1:7777 root@212.64.14.155`，然后打开
  `http://127.0.0.1:17777/?token=<panel.token>`。

### 第 5 步：启动远程服务端

在远程 `/root/terraria-tunnel` 目录后台启动服务端，日志写入 `server.log`，PID 写入 `server.pid`：

```sh
cd /root/terraria-tunnel
nohup java -Xmx128m -Dfile.encoding=UTF-8 \
  -cp 'build/classes:lib/*' tunnel.quic.bootstrap.Main server config/server.yml \
  > server.log 2>&1 &
echo $! > server.pid
```

检查启动是否成功：

```sh
sleep 1
grep -m1 'server=LISTENING' server.log
grep -m1 'panel=LISTENING' server.log
ps -p "$(cat server.pid)" -o pid,cmd
ss -lntup | grep -E ':(7443|7777)\b'
```

看到 `server=LISTENING` 且 `7443` 处于 LISTEN 即表示服务端就绪。查看实时日志：

```sh
tail -f /root/terraria-tunnel/server.log
```

停止或重启服务端（只操作 `server.pid` 对应的进程）：

```sh
cd /root/terraria-tunnel
if [ -f server.pid ] && kill -0 "$(cat server.pid)" 2>/dev/null; then
  kill "$(cat server.pid)"
  while kill -0 "$(cat server.pid)" 2>/dev/null; do sleep 0.2; done
fi
# 需要重启时，重新执行上面带 nohup 的启动命令
```

修改 `server.yml` 后必须执行上述停止再启动步骤才会生效，Launcher 和命令行模式都不支持热重载。

### 第 6 步：配置本机客户端

本机客户端工作目录是 `runtime/launcher/`（被 `.gitignore` 忽略），其中需要三个文件：

- `server-public.pem`：服务端公钥，已在第 3 步准备；
- `client.token`：与服务端 `config/zhh.token` 内容一致的凭据，已在第 3 步同步；
- `client.yml`：客户端配置。

当前 `runtime/launcher/client.yml` 的等价关键内容如下（未列出的 `limits` 字段使用默认值；实际由 Launcher
生成时会写出全部默认项）：

```yaml
transport: tcp
server:
  endpoint: 212.64.14.155:7443
  trustedPublicKeyFile: ./server-public.pem
  clientId: zhh
  credentialFile: ./client.token
  connections: 1
mappings:
  - id: website
    protocol: tcp
    remotePort: 9200
    localAddress: 127.0.0.1:9090
filters:
  log: 10
limits:
  maxDatagram: 1350
panel:
  listen: 127.0.0.1:9091
  refreshMillis: 1000
```

注意：`server.endpoint` 必须指向远程公网 `212.64.14.155:7443`；客户端 `mappings.remotePort: 9200`
必须落在服务端 `clients.zhh.ports: [9090, 9200]` 授权范围内；`server.connections: 1` 与服务端
`limits.sessionsPerClient: 1` 对齐。

### 第 7 步：启动本机业务与客户端

先确认本机要发布的业务服务已在 `127.0.0.1:9090` 监听（按你本机实际的业务程序启动，本案例只负责映射；
若尚未启动，公网 9200 建立连接后会转发失败）：

```powershell
netstat -ano | findstr ":9090 "
```

然后二选一启动客户端。

**方式 A：直接用命令行启动客户端（推荐用于排查/常驻终端）**

```powershell
cd E:\内网穿透基础设施\quic-port-tunnel-v2
java -Dfile.encoding=UTF-8 -cp "lib/*;build/classes" tunnel.quic.bootstrap.Main client runtime\launcher\client.yml
```

看到类似日志表示连接和注册成功：

```text
panel=LISTENING role=client listen=127.0.0.1:9091
client=zhh state=READY session=... link=0 thread=...
```

按 `Ctrl+C` 停止客户端。

**方式 B：使用客户端 Launcher（网页编辑/一键启停）**

因为本机业务已经占用 `9090`，Launcher 默认页面端口 `127.0.0.1:9090` 会冲突，建议使用独立 launcher
配置（例如在项目根目录创建 `config/launcher-local.yml`）：

```yaml
listen: 127.0.0.1:9093
workDir: ../runtime/launcher
```

启动 Launcher：

```powershell
powershell -File scripts\launcher.ps1 config\launcher-local.yml
```

打开 `http://127.0.0.1:9093/`，页面会读取 `runtime/launcher/launcher.config.json` 中的已有配置和
工作目录文件。确认配置后点击“启动”即可启动 `Main client client.yml` 子进程，点击“停止”结束。
Launcher 每次保存会重写 `runtime/launcher/client.yml`；如果直接手改 YAML，Launcher 下次保存前也要在
页面中同步。若已有手工启动的客户端在运行，先停止它再在 Launcher 中启动，避免同一 `clientId` 多连接被
服务端 `sessionsPerClient: 1` 限制或重复占用。

### 第 8 步：验证公网访问与面板

客户端变为 `READY` 后，在远程确认映射端口已绑定：

```sh
cd /root/terraria-tunnel
grep -E 'state=READY|mapping=website' server.log | tail -5
ss -lntup | grep -E ':(7443|9200|7777)\b'
```

远程日志应出现 `mapping=website protocol=tcp port=9200`，`ss` 中应看到 `9200` 由 java 监听。
在本机验证公网端口（仅检查端口可达）：

```powershell
Test-NetConnection 212.64.14.155 -Port 9200
```

如果本机 9090 是 HTTP 服务，再执行：

```powershell
curl.exe http://212.64.14.155:9200/
```

否则用该业务对应的客户端连接 `212.64.14.155:9200` 验证。面板地址：

- 本机客户端观测面板：`http://127.0.0.1:9091/`
- 远程服务端观测面板：`http://212.64.14.155:7777/?token=<panel.token>`（或按第 4 步 SSH 转发到本地访问）

### 第 9 步：修改配置与日常重启

**修改远程服务端配置**：登录远程编辑 `/root/terraria-tunnel/config/server.yml`（例如新增授权端口、
修改 `panel.listen` 或切换 `transport`），然后按第 5 步的停止/启动命令重启服务端，并检查
`server=LISTENING`。如果修改了 `identity.p12`，还要重新导出并同步 `server-public.pem` 到本机。

**修改本机客户端配置**：

- 用 Launcher 时：在页面修改后先保存，再点击“停止”→“启动”；保存只更新工作目录中的 `client.yml`，
  不会改变正在运行的子进程。
- 用命令行时：停止当前 `Main client`，编辑 `runtime/launcher/client.yml`，重新执行第 7 步的方式 A。

**两端需要同步修改的场景**：

- 修改映射端口：客户端 `mappings[].remotePort` 与服务端 `clients.<clientId>.ports` 同时更新；
- 新增映射：客户端增加条目，服务端确认协议在 `protocols`、端口在 `ports`；
- 切换 `transport`：两端同时把 `tcp` 改为 `quic` 或反向，并放行对应 TCP/UDP 端口；
- 调整多连接：客户端 `server.connections` 不超过服务端 `limits.sessionsPerClient`；
- 更新程序：本机重新构建并上传 `build/classes`（必要时 `lib`），然后重启远程服务端和本机客户端。

**停止全部进程**：

```powershell
# 本机：命令行客户端按 Ctrl+C；Launcher 启动的在页面点“停止”
```

```sh
# 远程：只停止 server.pid 记录的隧道服务端进程
cd /root/terraria-tunnel
[ -f server.pid ] && kill "$(cat server.pid)" 2>/dev/null || true
```

## 首版边界

- 静态映射；REGISTER 一次携带整批映射，失败整批回滚。
- `transport: quic` 时 TCP 每个访客一条 QUIC 双向流；UDP 每个访客地址一条关联流，载荷走 DATAGRAM。`transport: tcp` 时所有逻辑流复用一条 TLS/TCP 连接，帧类型为 OPEN/DATA/FIN/CLOSE/DATAGRAM；控制流固定 streamId 0，客户端流号 0/4/8…，服务端 1/5/9…，UDP 载荷走 DATAGRAM 帧。TCP 模式下连接级读暂停会把背压传回对端，因此存在跨流队头阻塞。
- 应用层 UDP 重试队列为 0：预算不足或 native 队列满时丢弃并计数。
- 每条流创建一个轻量 MUX，结束即释放；不实现 MUX 实例复用池。
- 多连接模式每条连接独立拥塞窗口、流控窗口、TCP 预算和 TCP/UDP 配额；客户端总内存上界约为连接数乘以单连接预算。服务端 `ioThreads > 1` 时通过 `SO_REUSEPORT` 让每个 EventLoop 各有一个同端口 UDP socket，连接按内核分发；JDK 11 不支持该选项，需 Linux + JDK 17。远端 2 vCPU 回环调优后，QUIC 16 KiB `maxDatagram` + 2 连接 + 2 个服务端 EventLoop + 64 KiB `tcpChunk` 达到 628.2 Mbps / 1.608 核（390.7 Mbps/核），旧版 0.4.1 对照为 605.1 Mbps / 1.716 核（352.6 Mbps/核），**仅在回环/LAN 大 MTU 下**基本持平并略优；同配置重复轮次约 540–628 Mbps，未调优的 1350 B 单连接为 256.4 Mbps / 1.451 核（176.7 Mbps/核）。主要收益来自减少逐包收发次数，逐包成本归因仍见验收 §4.8–§4.10。MTU 1500 + netem 的 WAN 复测（§4.11，见 [wan-comparison.md](evidence/wan-comparison.md)）显示：干净链路 32 并发下旧版 TCP 仍快 1.3–2.5 倍；0.5–1% 丢包下 QUIC 快 2.5–3.2 倍。公网跨机对照仍未执行。
- 不包含 HTTP Host/SNI 路由、动态映射刷新和管理界面。

## 验收

见 [evidence/verification.md](evidence/verification.md)。设计正文与线协议编号是唯一来源；实现中的类注释标注了对应需求编号。TCP/TLS 与旧版 0.4.1 的本机回环对照见验收 §4.12：单连接 16 并发基本持平，`connections=2` 时 16/32 并发吞吐和尾延迟均优于旧版；原始数据在 [tcp-vs-legacy-local-final.json](evidence/tcp-vs-legacy-local-final.json)。
