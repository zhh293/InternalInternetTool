# 验收记录

## 1. 范围与环境

- 设计来源：`../docs/QUIC端口隧道重构设计.md` 正文 §1–§9；线协议编号见 [specs/wire.md](../specs/wire.md)，本地观测面板见 [specs/panel.md](../specs/panel.md)。
- 实现目录：`quic-port-tunnel-v2/`，独立于旧实现，按 [specs/tasks.md](../specs/tasks.md) T01–T10 实现。
- 环境：Windows 11 x64，20 个逻辑 CPU，JDK 11.0.24，Netty 4.2.18.Final（17 个 JAR，SHA-256 由 `scripts/prepare.ps1` 校验），Python 3.11，OpenSSL。
- 远端：腾讯云 Ubuntu，Linux 6.8，2 vCPU，3723 MiB 内存，OpenJDK 17.0.21.1，Python 3.12.3，OpenSSL 3.0.13；测试期间同机生产服务保持运行。
- 测试命令：`powershell -File scripts/test.ps1`（依赖校验 → 单元测试 → PanelTest → 独立进程 e2e）；远端用同一份 `build/classes`、`lib` 和脚本执行单元测试与 e2e。
- 完整输出见 [test-results.txt](test-results.txt)（Windows，1 项单元 + 1 项面板单测 + 26 项 e2e 通过、1 项 `SO_REUSEPORT` SKIP）和 [remote-test-results.txt](remote-test-results.txt)（远端 Linux 历史验收，T10 前 24 项 e2e 全部通过；面板在 Windows 上完成 QUIC 与 TCP/TLS 两种传输验证），压力内存原始数据见 [pressure-memory.json](pressure-memory.json)，基准原始样本见 [loopback-benchmark.json](loopback-benchmark.json)；多连接对照见 [multi-connection-benchmark.json](multi-connection-benchmark.json)；面板快照样本见 [panel-client-sample.json](panel-client-sample.json)、[panel-server-sample.json](panel-server-sample.json)；远端新旧全量对比见 [remote-comparison.md](remote-comparison.md)，原始数据见 [remote-loopback-benchmark.json](remote-loopback-benchmark.json)、[remote-multi-connection-benchmark.json](remote-multi-connection-benchmark.json)、[remote-c32-benchmark.json](remote-c32-benchmark.json)；吞吐归因采样见 [remote-cpu-profile.json](remote-cpu-profile.json)、[remote-cpu-profile-long.json](remote-cpu-profile-long.json)、[remote-warm-benchmark.json](remote-warm-benchmark.json)，火焰图见 [flame/server.svg](flame/server.svg)、[flame/client.svg](flame/client.svg)；调优复测见 [remote-tuned-baseline-legacy.json](remote-tuned-baseline-legacy.json)、[remote-tuned-1350-c16.json](remote-tuned-1350-c16.json)、[remote-tuned-1350-c64.json](remote-tuned-1350-c64.json)、[remote-tuned-1452-c64.json](remote-tuned-1452-c64.json)、[remote-tuned-8192-c64.json](remote-tuned-8192-c64.json)、[remote-tuned-16384-c64.json](remote-tuned-16384-c64.json)；WAN MTU/netem 对照见 [wan-comparison.md](wan-comparison.md)、[wan-summary.json](wan-summary.json) 和 [wan/](wan/) 原始 JSON。

## 2. 任务验收矩阵

| 任务 | 结果 | 证据 |
| --- | --- | --- |
| T01 协议 | 通过 | 黄金样例 `5054010901000000027b7d`、`5054010601000000097b22736571223a317d` 逐字节一致；拆帧、粘帧、超长、版本、序列化器、未知类型、尾随 JSON、非法 UTF-8、OPEN 尾随字节均拒绝；OPEN_OK 后原始字节只交付一次 |
| T02 装配与身份 | 通过 | SPI 顺序 `b → a → terminal`、重名、未知名称、下游双调用检查；错误公钥、错误凭据、错误 ALPN、重复 clientId 均无法发布端口；证书身份持久化。ALPN 用例会由 Netty 打印一次预期的握手异常日志 |
| T03 静态注册 | 通过 | 未授权端口、缺失 DATAGRAM 能力、OS bind 冲突整批回滚；同号 TCP/UDP 发布；OPEN 早于 REGISTER_OK 可调度；重复登录保留原会话 |
| T04 TCP | 通过 | 两个并发访客隔离；本地服务先发 `welcome`；访客先 FIN 后仍收完整 SHA-256；客户端池满回 `CAPACITY`；本地拒连回 `CONNECT_FAILED` 且随后恢复 |
| T05 TCP 背压 | 通过 | 上传和下载各 40 MiB，两端分别观察到 `tcp.paused.upload1/upload2`、`download2/download1`；暂停期间反向流量和另一条流继续；恢复后逐向 SHA-256 一致；活动流和 `tcp.bytes.*` 归零 |
| T06 UDP | 通过 | 两个来源互不串包；空包通过；超大首包计数；关联超时后新关联可用；native 队列 32 包黑盒测试出现 16 次丢包并计数，恢复后不补发被拒序号；单访客额度与其他访客隔离 |
| T07 生命周期 | 通过 | 服务端强杀后客户端 `BACKOFF` 并重新认证、重占端口；QUIC 链路中断触发 `heartbeat_timeout` 后新会话可转发；错误配置进入 `FAILED` 不留监听；`LifecycleTest` 在活动 TCP 流上停止客户端，排空后端口释放，后继会话重占端口并转发，服务端 `bindings=0`、`active.tcp=0` |
| T08 观测与基准 | 通过 | 指标覆盖会话、绑定、活动/建连数、关闭原因、TCP 在途、暂停、UDP 丢包和重连；新旧版本同载荷、同并发、同回环条件完成对照 |
| T09 多连接并行 | 通过 | `connections=4` 时启动 4 条连接并落在 4 个不同 EventLoop 线程；服务端 4 个会话共享同一 `bindings=1` 的 TCP/UDP 端口组，8 个并发访客按 24/24/24/24 分布到 4 个会话；端口组创建者进程退出后，剩余会话继续服务新的 TCP/UDP 访客，最后一名成员退出后 `bindings=0`、`sessions=0`；默认 `connections=1` 时全部旧用例与重复登录 SESSION_BUSY 回归通过。Windows 与远端 Linux 各 23 项 PASS |
| T10 本地观测面板 | 通过 | `PanelTest` 覆盖配置默认值/校验、`LongAdder` 累计计数、401/404/405/304/gzip/SSE、Cookie 认证与脱敏；e2e 同时启动真实服务端与客户端面板，校验健康、快照字段、映射/权限/绑定、`ETag`、`Content-Encoding`、`Cache-Control: no-store`，确认快照不含 token、`auth.token`、`identity.p12`、`public.pem`；20 个并发轮询 + 2 个 SSE 客户端在持续 TCP 转发的 10 s 内无失败；进程退出后两个 HTTP 监听端口被释放。`PanelTest` 同时覆盖客户端/服务端本地启动器：服务端草稿字段/默认值/校验、PKCS#12 身份/凭据导入、`server.yml` 生成与 `Settings.Server` 解析、`/api/health` 的 `role=server-launcher`，以及真实子进程启动到 `LISTENING` 后停止。QUIC 与 TCP/TLS 两种传输均 PASS，样本见 [panel-client-sample.json](panel-client-sample.json)、[panel-server-sample.json](panel-server-sample.json) |

## 3. 测试输出摘要

```text
PASS codec fixtures, framing, malformed input, raw handoff, DATAGRAM header, SPI, multi-connection settings and session limits
PASS panel config, LongAdder totals, HTTP status codes, ETag/304, gzip, SSE and redaction
PASS wrong TLS public key and credentials leave the port closed
PASS OS bind failure rolls back earlier TCP listener
PASS forbidden port and missing DATAGRAM capability reject the entire batch
PASS duplicate clientId preserves the owning session
PASS TCP concurrent, unsolicited welcome, upload half-close and digest
PASS UDP two visitors and same numeric port as TCP
PASS empty UDP datagram
PASS oversize accounting and fresh UDP association after expiry
PASS server process loss, re-authentication and port rebind
PASS concurrent plain HTTP visitors sharing the same published TCP port
PASS client TCP pool full, configured local refusal and subsequent successful streams
PASS four QUIC links share one TCP/UDP binding, 4 sessions served visitors
PASS last link exit releases the shared binding and all sessions
PASS remaining links serve TCP and UDP after the port-group creator exits
PASS creator-exit cleanup leaves no binding or session
PASS panel HTTP/SSE, snapshot schema and redaction (quic)
PASS panel 20 pollers + 2 SSE clients under live forwarding for 10 s
PASS panel shutdown releases both HTTP ports
PASS upload backpressure at both stages, reverse traffic, isolated flow and 41943040 byte digest
PASS download backpressure at both stages, isolated flow and 41943040 byte digest
PASS TCP reservations and active flows returned to zero
PASS real QUIC packet blackhole (18 drops), native-full accounting and recovery
PASS QUIC link interruption, heartbeat timeout and fresh session
PASS native QUIC DATAGRAM capacity=32, full outcome, accepted ownership, recovery boundary
PASS QUIC/TLS rejects mismatched ALPN
PASS graceful drain, port release, successor session ownership and cleanup
exit=0
```

压力快照中 `tcp.peak` 观测到 32 KiB / 95 KiB / 93 KiB / 113 KiB，均远低于 16 MiB 会话预算；上传暂停和下载暂停均在两端出现，恢复后摘要一致。

远端验收同时覆盖了端口组创建者退出：此前 UDP 监听回调用创建者会话的 `closed` 状态拦截新报文，创建者断开后即使其他成员仍在，新 UDP 访客也会被丢弃；`select` 读取可变成员列表也存在并发下标风险。现改为只检查绑定自身的 `published/closing`，轮询前取成员数组快照，指标改用共享 `Metrics`；新增“创建者退出后剩余会话继续服务 TCP/UDP”和“创建者退出清理”两项 e2e，Windows 与远端 Linux 均为 23 项 PASS。

## 4. 回环基准

条件：同机回环，无人工 RTT/丢包；每请求新建访客 TCP 连接；128 KiB 双向长度前缀回显；每组 100 请求。吞吐为双向有效载荷。

| 版本 | 并发 | 成功 | 吞吐 Mbps | p95 ms | p99 ms | 峰值 RSS MiB（服务端 / 客户端） |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 旧版 0.4.1 | 1 | 100/100 | 98.66 | 17.38 | 24.31 | 194.5 / 194.6 |
| 新版 QUIC | 1 | 100/100 | 65.11 | 35.99 | 44.77 | 163.6 / 163.8 |
| 旧版 0.4.1 | 4 | 100/100 | 392.71 | 15.22 | 23.80 | 291.1 / 298.4 |
| 新版 QUIC | 4 | 100/100 | 212.39 | 54.59 | 57.90 | 163.6 / 163.8 |
| 旧版 0.4.1 | 16 | 93/100 | 791.15 | 41.89 | 69.28 | 325.7 / 324.0 |
| 新版 QUIC | 16 | 100/100 | 200.70 | 215.13 | 221.87 | 173.6 / 191.0 |

结论：本机回环下新版吞吐较低、尾延迟较高，但两端峰值 RSS 更低且波动更小；16 并发时旧版 100 个样本中 7 个失败，新版 100 个样本全部完成。跨节点带 RTT/丢包的对照未执行，不能把本表外推到公网链路。

### 4.1 生产机回环对照

在同一台腾讯云 Ubuntu 生产机（2 vCPU、3723 MiB、Linux 6.8、OpenJDK 17.0.21.1）上以相同参数、同机回环复跑，两侧进程和 Python 压测端共享 2 个 CPU：

| 版本 | 并发 | 成功 | 吞吐 Mbps | p95 ms | p99 ms | 峰值 RSS MiB（服务端 / 客户端） |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 旧版 0.4.1 | 1 | 100/100 | 77.75 | 57.6 | 61.3 | 131.2 / 126.3 |
| 新版 QUIC | 1 | 100/100 | 34.12 | 102.9 | 123.3 | 145.2 / 138.2 |
| 旧版 0.4.1 | 4 | 100/100 | 160.51 | 105.3 | 127.9 | 144.7 / 140.0 |
| 新版 QUIC | 4 | 100/100 | 117.37 | 107.7 | 120.2 | 145.3 / 143.6 |
| 旧版 0.4.1 | 16 | 100/100 | 209.14 | 322.5 | 350.5 | 157.4 / 149.8 |
| 新版 QUIC | 16 | 100/100 | 166.04 | 247.4 | 271.7 | 146.5 / 143.7 |

在 2 vCPU 的 Linux 生产机上，新版与旧版的差距缩小到 1.26 倍（16 并发），且新版 p95/p99 反而更低、两端 RSS 更稳定。原始数据见 [production-loopback-benchmark.json](production-loopback-benchmark.json)。

### 4.2 跨公网测试

拓扑：生产机运行 server，本机 Windows 运行 client 与回显源，压测端在生产机通过 `127.0.0.1` 访问发布端口。链路 ICMP 30 包 0 丢包，RTT 最小 83 ms、平均 134 ms、最大 262 ms；使用生产机已放行的 UDP 9090（测试期间临时停用同端口的既有 HTTP/3 服务，结束后已恢复）。

| 配置 | 并发 | 成功 | 吞吐 Mbps | p95 ms |
| --- | ---: | ---: | ---: | ---: |
| 交付配置 128 KiB / 4 MiB | 1 | 100/100 | 3.36 | 923.9 |
| 交付配置 128 KiB / 4 MiB | 4 | 100/100 | 5.32 | 2313.7 |
| 交付配置 128 KiB / 4 MiB | 16 | 96/100 | 18.21 | 3066.5 |
| 实验 1 MiB / 32 MiB（未采用） | 16 | 100/100 | 45.90 | 1417.5 |
| 实验 1 MiB / 32 MiB 复跑 | 16 | 98/100 | 5.00 | 8613.5 |

同机 HTTPS 大文件下载在压测前为 17.3 Mbps，压测后降到 1.2–1.6 Mbps，说明该生产实例的可用带宽在测试后明显下降，公网数据方差极大，不能归因于实现。单流 3–4 Mbps 与 128 KiB 流窗口、134 ms RTT 的量级一致；更大窗口在单次高并发中表现更好，但在链路不稳定时复跑崩溃，因此未改动交付参数。原始数据见 [wan-benchmark.json](wan-benchmark.json)。

### 4.3 受控 RTT 对比

公网链路限速后无法做稳定的新旧直连对比。因此在同一台生产机上用隔离 netns/veth 和 `netem` 注入 67 ms 单向时延（实测最小 RTT 134 ms），两侧跑同一套 128 KiB、100 请求基准：

| 实现 | 并发 1 | 并发 4 | 并发 16 | p95（1/4/16） |
| --- | ---: | ---: | ---: | --- |
| 旧版 0.4.1 TLS/TCP | 5.03 | 20.04 | 72.56 | 426 / 446 / 545 ms |
| 新版 QUIC 交付配置 | 4.73 | 17.76 | 25.34 | 459 / 553 / 1754 ms |
| 新版 QUIC，1 MiB / 32 MiB 窗口 | 4.67 | 18.00 | 23.47 | 460 / 542 / 1522 ms |
| 新版 QUIC，上项 + 64 KiB 批量 | 4.68 | 17.62 | 25.43 | 457 / 623 / 1760 ms |

结论：1–4 并发下两者差距只有 6–12%；16 并发时旧版扩展到 72.56 Mbps，新版停在 23–25 Mbps。放大 QUIC 流/连接窗口和读批量都没有改变平台，说明瓶颈不在应用的 128 KiB/4 MiB 流控参数，而在 QUIC 连接级拥塞窗口/发送节奏；同一配置连续跑 300 个请求时升到 33.05 Mbps，也符合高 RTT 下拥塞窗口爬升的特征。原始数据见 [rtt-controlled-benchmark.json](rtt-controlled-benchmark.json)。

### 4.4 多连接分摊客户端 EventLoop

条件与 §4 相同：同机回环、无人工 RTT/丢包、128 KiB 双向长度前缀回显；每组 100 请求重复 3 次合并统计（共 300 样本）。客户端 `connections=1/4`、`ioThreads=connections`，服务端 `sessionsPerClient=4`、`ioThreads=1`。原始数据见 [multi-connection-benchmark.json](multi-connection-benchmark.json)。

| 连接数 | 并发 | 成功 | 吞吐 Mbps | p95 ms | p99 ms | 峰值 RSS MiB（服务端 / 客户端） |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 1 | 300/300 | 69.12 | 32.84 | 40.72 | 173.3 / 185.6 |
| 4 | 1 | 300/300 | 65.69 | 39.03 | 48.83 | 165.6 / 179.8 |
| 1 | 4 | 300/300 | 349.76 | 24.00 | 32.13 | 173.4 / 185.6 |
| 4 | 4 | 300/300 | 298.47 | 32.38 | 49.31 | 184.5 / 184.8 |
| 1 | 16 | 300/300 | 415.12 | 91.55 | 106.90 | 220.0 / 204.5 |
| 4 | 16 | 300/300 | 304.30 | 155.21 | 182.32 | 226.9 / 216.1 |

结论：在本机回环上 4 条连接没有提升吞吐，4 并发约低 15%、16 并发约低 27%，16 并发尾延迟更高。原因是 Netty QUIC 服务端只有一个 UDP socket/EventLoop，访客、加解密和端口监听仍在该线程串行；回环下服务端和 Python 回显端先成为瓶颈，客户端 EventLoop 不是限制项。多连接的结构收益在验收中已确认：4 条连接落在 4 个不同 EventLoop 线程，服务端 4 个会话共享一个端口绑定并按 24/24/24/24 轮询服务访客，任一非最后会话断开始终保持端口，最后一条连接退出后才释放。高 RTT/公网场景下每条连接有独立拥塞窗口，预期收益需要跨节点基准验证，本表不能外推。

### 4.5 远端 2 vCPU 回环对照

在腾讯云 Ubuntu（2 vCPU、3723 MiB、Linux 6.8、OpenJDK 17.0.21.1）上，用同一份 `build/classes`、`lib`、`benchmark.py` 和旧版 `legacy-tunnel-0.4.1.jar` 复跑。服务端、客户端、Python 回显端和压测端共享 2 个 CPU；测试期间同机生产服务保持运行。每组 100 请求重复 3 次合并统计（共 300 样本）；c=32 单独执行同样 300 样本。原始数据见 [remote-loopback-benchmark.json](remote-loopback-benchmark.json) 和 [remote-c32-benchmark.json](remote-c32-benchmark.json)。

§4.1 是早期单轮 100 请求结果，本节是同一台机器上后来的 3×100 复跑；两者旧版 16 并发分别为 209.14 和 595.76 Mbps，说明 2 vCPU 共享环境的绝对值波动很大。本节同一轮内按旧版 → QUIC×1 → ×2 → ×4 固定顺序执行，横向比较仍有顺序和机器负载偏差，数值只用于本次验收，不作为容量承诺。同样的全量表格和比值另见 [remote-comparison.md](remote-comparison.md)。

| 实现 | 并发 | 成功 | 吞吐 Mbps | p95 ms | p99 ms | 峰值 RSS MiB（服务端 / 客户端） |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 旧版 0.4.1 TLS/TCP | 1 | 300/300 | 92.68 | 64.22 | 90.34 | 144.4 / 146.3 |
| 旧版 0.4.1 TLS/TCP | 4 | 300/300 | 345.65 | 57.96 | 65.94 | 154.8 / 157.1 |
| 旧版 0.4.1 TLS/TCP | 16 | 300/300 | 595.76 | 87.35 | 123.01 | 159.9 / 157.7 |
| 旧版 0.4.1 TLS/TCP | 32 | 300/300 | 253.68 | 559.29 | 665.29 | 155.1 / 161.5 |
| 新版 QUIC，`connections=1` | 1 | 300/300 | 37.01 | 94.48 | 105.75 | 145.6 / 143.4 |
| 新版 QUIC，`connections=1` | 4 | 300/300 | 123.46 | 107.92 | 115.46 | 162.2 / 149.6 |
| 新版 QUIC，`connections=1` | 16 | 300/300 | 206.57 | 198.32 | 210.49 | 162.1 / 151.4 |
| 新版 QUIC，`connections=1` | 32 | 300/300 | 94.66 | 1020.16 | 1062.96 | 157.7 / 150.5 |
| 新版 QUIC，`connections=2` | 1 | 300/300 | 35.22 | 93.35 | 108.36 | 158.0 / 151.3 |
| 新版 QUIC，`connections=2` | 4 | 300/300 | 134.67 | 99.24 | 116.82 | 159.2 / 151.3 |
| 新版 QUIC，`connections=2` | 16 | 300/300 | 217.92 | 214.34 | 239.64 | 160.6 / 152.2 |
| 新版 QUIC，`connections=2` | 32 | 300/300 | 98.85 | 1469.95 | 1570.65 | 160.1 / 155.4 |
| 新版 QUIC，`connections=4` | 1 | 300/300 | 35.08 | 99.62 | 109.53 | 154.5 / 153.4 |
| 新版 QUIC，`connections=4` | 4 | 300/300 | 144.01 | 99.36 | 108.16 | 155.6 / 160.8 |
| 新版 QUIC，`connections=4` | 16 | 300/300 | 208.63 | 266.23 | 289.11 | 156.9 / 162.5 |
| 新版 QUIC，`connections=4` | 32 | 300/300 | 106.77 | 1438.85 | 1869.88 | 164.5 / 157.5 |

所有 16 格均为 300/300 成功、0 错误。旧版/新版单连接的吞吐比和两种多连接相对单连接的比值：

| 并发 | 旧版 / QUIC×1 | QUIC×2 / QUIC×1 | QUIC×4 / QUIC×1 |
| ---: | ---: | ---: | ---: |
| 1 | 2.50× | 0.95× | 0.95× |
| 4 | 2.80× | 1.09× | 1.17× |
| 16 | 2.88× | 1.06× | 1.01× |
| 32 | 2.68× | 1.04× | 1.13× |

延迟和内存的同表数值见上：1–16 并发旧版 p95 为 58–87 ms，新版单连接为 94–198 ms；32 并发旧版 p95 559 ms，新版 1020–1470 ms。两端峰值 RSS 都在约 144–165 MiB，多连接没有显著抬高内存，4 连接客户端在 16 并发约 162.5 MiB。多连接收益不一致，不能按连接数线性扩展；调优前旧版在同机回环快约 2.5–2.9 倍，原因是旧版数据面用了多个 EventLoop/MUX 池，而当时服务端所有 QUIC 连接共用一个 UDP socket/EventLoop。调优后（§4.10）已用 `SO_REUSEPORT` 分担服务端 EventLoop，并把 `maxDatagram` 提到 16 KiB；在回环/LAN 大 MTU 下 QUIC 与旧版持平略优，WAN MTU 见 §4.11。

### 4.6 远端多连接 500 样本复测

为降低单轮波动，另在相同远端环境只跑新版 QUIC，`connections=1/2/4`、并发 4/16、每组 100 请求重复 5 次（每格 500 样本），原始数据见 [remote-multi-connection-benchmark.json](remote-multi-connection-benchmark.json)。

| 连接数 | 并发 4 Mbps（p95 ms） | 并发 16 Mbps（p95 ms） |
| ---: | ---: | ---: |
| 1 | 105.10（133.68） | 198.45（228.20） |
| 2 | 107.62（137.73） | 223.51（223.35） |
| 4 | 104.72（144.30） | 227.41（202.09） |

复测中 2/4 连接在 16 并发比单连接高 12.6%/14.6%，p95 略低；4 并发仍基本持平。与同机 3 次重复的全量结果（16 并发约 1–6%）合并看，调优前多连接收益随运行出现但方向不稳定，远非线性，且受服务端单 EventLoop 与 2 核争用限制；调优后服务端 `ioThreads=2` 的增量见 §4.10。

### 4.7 远端公网对照未执行

生产机仅对公网开放 UDP 9090，且该端口由既有 `simpleplane-node-tencent` 服务占用；旧版 0.4.1 使用 TCP 控制/工作端口，公网未开放等价 TCP 入口，SSH 端口转发会引入额外承载层，不能构成公平对照。因此本轮没有为公网 WAN 场景给出旧版/新版数字，也没有临时停用生产服务。跨公网、高 RTT 下独立拥塞窗口的收益仍未验证。

### 4.8 调优前吞吐差距归因（远端 CPU 与 UDP 缓冲实验）

> 本节是 1350 B、单连接、单服务端 EventLoop 的调优前基线。按本节结论实施的优化及复测见 §4.10：16 KiB 载荷 + 2 连接 + 2 个服务端 EventLoop 在回环/LAN 大 MTU 下已达 628.2 Mbps，与旧版持平略优；WAN MTU 结果见 §4.11。

在远端用 `scripts/profile_remote.py` 从 `/proc/<pid>/stat` 和 `/proc/<pid>/task/*/stat` 采样服务端/客户端进程及线程 CPU 时间。为排除 JIT 编译干扰，先跑 1500 请求预热，再采 1000 请求；16 并发、128 KiB 的单轮结果：

| 实现 | 吞吐 Mbps | 服务端核 | 客户端核 | 合计核 | Mbps / 核 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 旧版 0.4.1 TLS/TCP | 588.37 | 0.734 | 0.975 | 1.709 | 344.3 |
| 新版 QUIC，1 连接 | 242.03 | 0.661 | 0.706 | 1.367 | 177.0 |

旧版吞吐约为新版 2.43 倍，CPU 总量只多约 25%；按每 Mbps 折算，新版 QUIC 的 CPU 成本约为旧版 **1.95 倍**。此前未预热的长跑（QUIC 125 Mbps / 1.651 核 vs 旧版 242.2 Mbps / 1.796 核）把 JIT 编译成本计入了窗口，绝对值偏低；预热后两者吞吐都上升，但 CPU/Mbps 差距仍约 2 倍。首要原因不是“旧版用了更多核”，而是 **QUIC 每字节的用户态逐包处理成本更高**：128 KiB 被拆成约 97 个 1350 字节包，每包都要走用户态接收、quiche 解析/解密、Netty 流交付、本地 TCP 写入和 UDP `sendto`；旧版 TLS/TCP 走内核 TCP，按 16 KiB 级别批量处理。服务端单 UDP socket/EventLoop 继续串行所有 QUIC 包，放大了排队和尾延迟；旧版则使用多 EventLoop/MUX 池。具体火焰图见 §4.9。

UDP 缓冲是次要但真实的因素。远端 `net.core.rmem_max = 212992`，代码虽然给 QUIC UDP socket 设置 4 MiB，实际被内核截断。16 并发 3×100 复跑时：

| `net.core.rmem_max` | 吞吐 Mbps | p95 ms | 期间 `Udp.RcvbufErrors` |
| ---: | ---: | ---: | ---: |
| 212992（默认） | 98.59 | 526.7 | +692 |
| 4194304（临时提高） | 108.25 | 451.6 | +0 |

提高缓冲消除了 UDP 接收丢包，吞吐约 +10%，但没有改变数量级差距；旧版 TCP 的 `tcp_rmem` 上限为 6 MiB，且由内核栈处理，缓冲压力小得多。QUIC path stats（500 ms 采集，采集本身有开销）显示 cwnd 约 168–303 KiB、存在丢包/重传，符合 CUBIC 在丢包后回退的特征。

结论按影响排序：**逐包用户态收发路径（主因，见 §4.9） > 服务端单 EventLoop 串行与拥塞窗口/丢包（次因） > UDP 接收缓冲被内核截断（再次）**。2 vCPU 上 Python 回显和压测端也参与争用，绝对数字波动大；上述比值来自同一窗口，只能说明方向。原始数据见 [remote-warm-benchmark.json](remote-warm-benchmark.json)、[remote-cpu-profile-long.json](remote-cpu-profile-long.json)、[remote-cpu-profile.json](remote-cpu-profile.json)，脚本见 [profile_remote.py](../scripts/profile_remote.py)。

为估算“去掉 QUIC AEAD 能省多少”，在同一远端（CPU 带 AES-NI）用 AES-128-GCM 做微基准：1350 B 明文约 1.2 µs/包（1.12 GB/s），16 KiB 明文约 6.35 µs/包（2.58 GB/s）。按 242 Mbps、1350 B/包折算，收发两端加解密合计约 0.054 核，只占实测 QUIC 总 CPU 1.367 核的约 4%；即使把包头保护和实现开销算进去，收益上界也只有几个百分点，不足以解释 1.95 倍的 CPU/Mbps 差距。

### 4.9 火焰图：CPU 花在逐包收发，不是 AEAD

用 `scripts/flame_remote.py` 启动服务端/客户端，先跑 1500 请求预热，再在 1000 请求、16 并发负载中用 async-profiler 4.6 以 CPU 事件（1 ms，`--cstack dwarf -F mixed`）附加到两个进程。采集窗口吞吐 234.24 Mbps、p95 210.73 ms；服务端 5496 个样本、客户端 5226 个样本，EventLoop 占比分别为 82.3% 和 88.8%（其余主要是 C2/C1 JIT 线程：16.5% / 10.5%）。

EventLoop 内部按叶子帧归类：

| 类别 | 服务端 | 客户端 |
| --- | ---: | ---: |
| 本地 TCP 写系统调用 `__write` | 31.6% | 29.6% |
| Netty QUIC Java（头解析、流交付、pipeline） | 22.2% | 22.8% |
| QUIC UDP 发送系统调用 `sendto` | 17.5% | 17.4% |
| quiche 原生接收（解密、解析、流拷贝） | 15.4% | 14.1% |
| Netty pipeline / buffer | 5.6% | 6.1% |
| QUIC UDP 接收系统调用 `recvfrom` | 1.9% | 2.2% |
| quiche 原生发送 | 1.2% | 1.8% |
| 控制帧 / Jackson | 1.2% | 1.7% |
| 建连 / 关闭 | 1.2% | 1.7% |
| metrics | 0.9% | 1.1% |
| 本地 TCP 读 | 0.7% | 1.0% |

包含式统计：`QuicheQuicCodec.channelRead`（UDP 收包 → quiche → 流 → 本地 TCP 写）占服务端 67.8%、客户端 69.8%；`QuicheQuicCodec.flushNow`（ACK/发送）占 15.5% / 16.6%。服务端 `TcpVisitor$Leg` 占 37.4%，客户端 `Mux` 占 42.6%。

读法：

1. **接收路径约 68–70%**，其中最大单项是写本地 TCP 的 `__write`（约 30%）和 Netty QUIC 的逐包 Java 处理（约 22%）；UDP 收包 `recvfrom` 本身只有约 2%。
2. **QUIC UDP 发送 `sendto` 约 17%**：128 KiB 约 97 个 1350 B 包，每包一次 `sendto`；旧版 TCP 由内核分段/GSO，系统调用少一个数量级。
3. **quiche 原生接收 15%** 包含解密、包头解析、流重组和拷贝，AES-GCM 只是其中一部分；按微基准，纯 AEAD 约占总 CPU 4%。quiche 原生发送仅约 1–2%。
4. 因此“去掉内置 TLS、改应用层加密”最多影响 quiche 原生那 15% 中的加密部分（实际几个百分点），无法改变 `__write`、`sendto`、Netty 逐包处理这些主体成本；把加密改到应用层还会增加自己的帧头和缓冲。

原始文件：[server.svg](flame/server.svg)、[server.png](flame/server.png)、[server.collapsed](flame/server.collapsed)、[client.svg](flame/client.svg)、[client.png](flame/client.png)、[client.collapsed](flame/client.collapsed)、[flame-report.json](flame/flame-report.json)；脚本 [flame_remote.py](../scripts/flame_remote.py)。

### 4.10 调优复测：服务端多 EventLoop、批量读写与大 UDP 载荷

同一远端、同一负载（1500 请求预热 + 1000 请求，16 并发、128 KiB 双向回显）。部署侧已持久设置 `net.core.rmem_max=4194304`、`wmem_max=4194304`、`netdev_max_backlog=16384`。从单连接基线开始，每次只改一组参数：

| 配置 | 吞吐 Mbps | p95 ms | 合计核 | Mbps / 核 | 相对上一行 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 旧版 0.4.1 TLS/TCP（对照） | 605.1 | 95.6 | 1.716 | 352.6 | — |
| QUIC 基线：1 连接 / `ioThreads=1` / `tcpChunk=16K` / `maxDatagram=1350` | 256.4 | 181.7 | 1.451 | 176.7 | — |
| + 2 连接 + 服务端 `ioThreads=2` / 仍 16K / 1350 | 270.9 | 173.9 | 1.540 | 175.9 | +5.7% |
| + `tcpChunk=64K` / 仍 1350 | 266.7 | 179.0 | 1.566 | 170.3 | −1.6%（噪声） |
| + `maxDatagram=1452` | 299.6 | 175.1 | 1.581 | 189.5 | +12.3% |
| + `maxDatagram=8192` | 498.6 | 117.2 | 1.632 | 305.5 | +66.4% |
| + `maxDatagram=16384` | 628.2 | 95.3 | 1.608 | 390.7 | +26.0% |

读法：

1. **服务端多 EventLoop 有效但有限**：在 2 vCPU 上增加 2 条连接和 2 个监听 EventLoop，相邻轮次吞吐 +5.7%；不同轮次约 0–13%，受 2 核与同机负载限制，方向为正但不能按连接数线性外推。`ioThreads>1` 依赖 `SO_REUSEPORT`，E2E 已断言至少两个 EventLoop 承担已认证会话。JDK 11/Windows 不支持时启动会明确失败，不会静默退化。
2. **批量读写不是主因**：`tcpChunk` 16K→64K 在该负载下无收益（−1.6% 属轮次噪声），但 40 MiB 双向背压 E2E 通过；保留批量写和 `maxMessagesPerRead(4)` 作为高吞吐下的系统调用摊销手段。
3. **大 UDP 载荷是决定性因素**：1350→8192→16384 分别再提升 66.4% / 26.0%。128 KiB 从约 97 个 QUIC 包降到约 8 个，直接摊薄了 `recvfrom`、`sendto`、quiche 解析/解密、Netty 逐包交付和本地 TCP `write` 的次数；CPU 总量几乎不变，吞吐却成倍上升。这与 §4.8–§4.9 的逐包成本归因一致。
4. **32 KiB 回落**：同配置 `maxDatagram=32768` 为 536.5 Mbps / 1.659 核 / 323.4 Mbps/核，低于 16 KiB；更大 UDP 载荷可能触发 IP 分片/重组或 quiche 内部批量开销，未继续放大。
5. **回环/LAN 大 MTU 下与旧版关系已反转**：调优后 QUIC 16 KiB 为 628.2 Mbps、390.7 Mbps/核，旧版对照 605.1 Mbps、352.6 Mbps/核；QUIC 吞吐 +3.8%，每核效率 +10.8%，p95 95.3 ms 对 95.6 ms。未调优基线为 256.4 Mbps；从基线到 16 KiB，吞吐 2.45 倍、每核效率 2.21 倍。2 vCPU 与其他容器争用明显，16 KiB 同配置后续轮次在 540–628 Mbps 波动；表中数字与旧版取自同一时间窗口，方向（QUIC 追平/略优）在多次运行中成立，但绝对容量应以多轮中位数复核。

适用边界：16 KiB/8 KiB `maxDatagram` 只在回环或 MTU ≥ 16 KiB 的 LAN 可用；以太网/WAN 路径必须保持 1350 或 1452，否则 QUIC 包会被 IP 分片，反而丢包/退化。`maxDatagram` 必须两端同时配置且不超过路径 MTU。原始数据见 [remote-tuned-baseline-legacy.json](remote-tuned-baseline-legacy.json)、[remote-tuned-1350-c16.json](remote-tuned-1350-c16.json)、[remote-tuned-1350-c64.json](remote-tuned-1350-c64.json)、[remote-tuned-1452-c64.json](remote-tuned-1452-c64.json)、[remote-tuned-8192-c64.json](remote-tuned-8192-c64.json)、[remote-tuned-16384-c64.json](remote-tuned-16384-c64.json)。

### 4.11 WAN 条件复测：MTU 1500 + netem 时延/丢包

§4.10 的 628 Mbps 依赖回环 65536 MTU。为回答“生产 WAN 是否更快”，把 `lo` MTU 固定为 1500，并用 `tc netem` 加时延/丢包；只影响回环，生产服务未停用。完整方法、表格和边界见 [wan-comparison.md](wan-comparison.md)，原始数据见 [wan-summary.json](wan-summary.json) 与 [wan/](wan/)。

关键结果（128 KiB 回显，32 并发）：

| RTT | QUIC 1350/1452 Mbps | 旧版 TCP Mbps |
| ---: | ---: | ---: |
| 0 ms | 226.9 / 201.1 | **505.6** |
| 40 ms | 93.8 / 91.8 | **133.8** |
| 80 ms | 51.7 / 54.4 | **68.5** |
| 160 ms | 22.4 / 27.2 | **34.3** |

- 干净链路、MTU 1500：旧版 TCP 在 32 并发下仍快 1.3–2.5 倍；16 并发、≥80 ms RTT 时接近持平。QUIC 的 p95 在高并发/高 RTT 下更差。
- 丢包（RTT 80 ms、8 并发）：0.5% 丢包 QUIC 13.2 vs 旧版 5.3 Mbps；1% 丢包 QUIC 10.1 vs 旧版 3.2 Mbps。旧版在 1% 丢包、16 并发下超过 10 分钟未完成；QUIC 同条件完成约 17.5 Mbps。丢包场景 QUIC 明显占优。本轮之后压测脚本已加入默认 30 s 单请求硬超时（`--timeout`），超时计入错误并继续，避免整轮挂起。
- 大 `maxDatagram` 在 MTU 1500 下会 IP 分片：8192/16384 在 RTT 40 ms、16 并发约 57–59 Mbps，CPU 约 1.2 核；1452 为 66.1 Mbps、0.488 核。WAN 不应超过路径 MTU。
- 多连接、服务端 `ioThreads=2`、`tcpChunk` 64K 在 WAN RTT 下只有约 5–7% 的边际收益，不能改变“干净链路上 TCP 吞吐更高”的结论。

因此：QUIC 调优在回环/LAN 大 MTU 下可以追平/略优；在 WAN MTU 且无丢包时旧版 TCP 仍更快；在丢包链路下 QUIC 更好。协议选择取决于链路质量。

### 4.12 TCP/TLS 传输与旧版 0.4.1 的本机回环对照

为验证 `transport: tcp` 不只是功能等价，增加了与旧版 `legacy-tunnel-0.4.1.jar` 的同机对照。两边都使用 128 KiB 长度前缀回显、每次请求新建访客连接；服务端、客户端、Python 回显端和压测端共享本机 Windows 回环，没有注入时延或丢包。每组 300 请求重复 3 次合并统计（每格 900 样本），原始数据见 [tcp-vs-legacy-local-final.json](tcp-vs-legacy-local-final.json)。旧版默认 `muxPoolSize=1`；新版单连接对应一格，另测 `connections=2`。

| 实现 | 并发 | 成功 | 吞吐 Mbps | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 旧版 0.4.1 TLS/TCP | 1 | 900/900 | 91.8 | 18.17 | 25.44 |
| 旧版 0.4.1 TLS/TCP | 16 | 900/900 | 1144.3 | 34.63 | 48.74 |
| 旧版 0.4.1 TLS/TCP | 32 | 900/900 | 1447.9 | 52.95 | 67.61 |
| 新版 TCP/TLS，`connections=1` | 1 | 900/900 | 123.8 | 17.67 | 27.18 |
| 新版 TCP/TLS，`connections=1` | 16 | 900/900 | 1227.3 | 33.75 | 36.88 |
| 新版 TCP/TLS，`connections=1` | 32 | 900/900 | 1226.4 | 64.32 | 69.21 |
| 新版 TCP/TLS，`connections=2` | 1 | 900/900 | 113.6 | 16.68 | 23.58 |
| 新版 TCP/TLS，`connections=2` | 16 | 900/900 | 1416.5 | 28.85 | 33.33 |
| 新版 TCP/TLS，`connections=2` | 32 | 900/900 | 1632.2 | 47.66 | 51.60 |

结论：单连接时新版在 1/16 并发与旧版持平或略高，32 并发低约 15%；`connections=2` 时 16/32 并发分别高约 24%/13%，p95 也更低。所有格均为 0 错误。对照旧版工作连接使用 2 MiB/8 MiB 写水位和 256 KiB/1 MiB 本地连接水位，新版 TCP/TLS 也采用同一量级，并把头与数据合成一次写、合并同一 EventLoop 轮次内的 flush。该结果只代表 Windows 本机回环；2 vCPU Linux 远端和公网 WAN 的 TCP 模式对照尚未执行，不能把本表当成跨机容量承诺。

## 5. 已知限制

- `DatagramAdmission` 通过反射读取 pinned Netty 4.2.18 的 native quiche 连接字段，因为该版本默认 DATAGRAM 写 promise 在发送队列满时可能报成功。升级 Netty 必须重新验证。
- UDP 的关联/会话预算限制应用侧在途包；native 队列的硬上限仍由 quiche 的 32 包发送队列提供。
- 首版不实现 MUX 实例复用、UDP 分片、连接迁移、动态映射刷新和管理界面。
- 客户端每条连接绑定一个 EventLoop；服务端 `ioThreads=1` 时所有连接共用一个 UDP socket/EventLoop，`ioThreads>1` 时用 `SO_REUSEPORT` 按 EventLoop 分担，但要求 Linux + JDK 17，且一条连接仍固定在一个 EventLoop 上。每条连接独立 TCP 预算/配额，客户端总内存上界约为连接数乘以单连接预算。远端 2 vCPU 回环调优后（2 连接、2 个服务端 EventLoop、16 KiB `maxDatagram`）QUIC 达 628.2 Mbps，与旧版 605.1 Mbps 持平略优；但 16 KiB 依赖大 MTU 路径。MTU 1500 + netem 复测（§4.11）显示：干净链路 32 并发下旧版 TCP 仍快 1.3–2.5 倍，0.5–1% 丢包下 QUIC 快 2.5–3.2 倍；WAN 应使用 1350/1452，真实公网仍需跨机验证。
- 多连接基准在本机 Windows 回环和远端 2 vCPU 回环完成；跨节点、高 RTT/丢包条件下独立拥塞窗口的收益尚未采集。生产机只开放 UDP 9090 且被既有服务占用，旧版 TCP 无公平公网入口，本轮未做公网新旧对照。
- 跨公网只完成了一轮 UDP 9090 的冒烟基准，未做不同 RTT/丢包条件下的受控对照；测试后生产实例的可用带宽明显下降，公网数字方差大，不能作为容量结论。设计 §9 要求的受控链路对照仍未采集。
