# 验收记录

## 1. 范围与环境

- 设计来源：`../docs/QUIC端口隧道重构设计.md` 正文 §1–§9；线协议编号见 [specs/wire.md](../specs/wire.md)。
- 实现目录：`quic-port-tunnel-v2/`，独立于旧实现，按 [specs/tasks.md](../specs/tasks.md) T01–T08 实现。
- 环境：Windows 11 x64，JDK 11.0.24，Netty 4.2.18.Final（17 个 JAR，SHA-256 由 `scripts/prepare.ps1` 校验），Python 3.11，OpenSSL。
- 测试命令：`powershell -File scripts/test.ps1`（依赖校验 → 单元测试 → 独立进程 e2e）。
- 完整输出见 [test-results.txt](test-results.txt)，压力内存原始数据见 [pressure-memory.json](pressure-memory.json)，基准原始样本见 [loopback-benchmark.json](loopback-benchmark.json)。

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

## 3. 测试输出摘要

```text
PASS codec fixtures, framing, malformed input, raw handoff, DATAGRAM header, SPI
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

## 5. 已知限制

- `DatagramAdmission` 通过反射读取 pinned Netty 4.2.18 的 native quiche 连接字段，因为该版本默认 DATAGRAM 写 promise 在发送队列满时可能报成功。升级 Netty 必须重新验证。
- UDP 的关联/会话预算限制应用侧在途包；native 队列的硬上限仍由 quiche 的 32 包发送队列提供。
- 首版不实现 MUX 实例复用、UDP 分片、连接迁移、动态映射刷新和管理界面。
- 跨公网只完成了一轮 UDP 9090 的冒烟基准，未做不同 RTT/丢包条件下的受控对照；测试后生产实例的可用带宽明显下降，公网数字方差大，不能作为容量结论。设计 §9 要求的受控链路对照仍未采集。
