# 新旧版本远端对比（2 vCPU）

## 1. 条件

- 机器：腾讯云 Ubuntu，2 vCPU，3723 MiB，Linux 6.8，OpenJDK 17.0.21.1，Python 3.12.3。
- 路径：同机回环，无人工 RTT/丢包；测试期间同机生产服务保持运行，未临时停用。
- 负载：128 KiB 双向长度前缀回显，每个请求新建访客 TCP 连接；每组 100 请求重复 3 次合并统计（300 样本）。并发 32 单独执行同样 300 样本。
- 旧版：`legacy-tunnel-0.4.1.jar`（SHA-256 `eaada269...a8a`）。
- 新版：当前 `build/classes`，客户端 `connections=1/2/4`，服务端 `sessionsPerClient=4`、`ioThreads=1`（§2–§4 的调优前全量表）；§5.1 复测使用 2 连接、服务端 `ioThreads=2`、可配置 `maxDatagram` 和批量读写，并持久设置 UDP 缓冲 sysctl。
- 原始数据：[remote-loopback-benchmark.json](remote-loopback-benchmark.json)、[remote-c32-benchmark.json](remote-c32-benchmark.json)、[remote-multi-connection-benchmark.json](remote-multi-connection-benchmark.json)。

## 2. 全量数值

所有 16 格均为 300/300 成功、0 错误。

| 实现 | 并发 | 成功 | 吞吐 Mbps | p95 ms | p99 ms | 峰值 RSS MiB（服务端 / 客户端） |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 旧版 0.4.1 TLS/TCP | 1 | 300/300 | 92.68 | 64.22 | 90.34 | 144.4 / 146.3 |
| 旧版 0.4.1 TLS/TCP | 4 | 300/300 | 345.65 | 57.96 | 65.94 | 154.8 / 157.1 |
| 旧版 0.4.1 TLS/TCP | 16 | 300/300 | 595.76 | 87.35 | 123.01 | 159.9 / 157.7 |
| 旧版 0.4.1 TLS/TCP | 32 | 300/300 | 253.68 | 559.29 | 665.29 | 155.1 / 161.5 |
| 新版 QUIC，1 连接 | 1 | 300/300 | 37.01 | 94.48 | 105.75 | 145.6 / 143.4 |
| 新版 QUIC，1 连接 | 4 | 300/300 | 123.46 | 107.92 | 115.46 | 162.2 / 149.6 |
| 新版 QUIC，1 连接 | 16 | 300/300 | 206.57 | 198.32 | 210.49 | 162.1 / 151.4 |
| 新版 QUIC，1 连接 | 32 | 300/300 | 94.66 | 1020.16 | 1062.96 | 157.7 / 150.5 |
| 新版 QUIC，2 连接 | 1 | 300/300 | 35.22 | 93.35 | 108.36 | 158.0 / 151.3 |
| 新版 QUIC，2 连接 | 4 | 300/300 | 134.67 | 99.24 | 116.82 | 159.2 / 151.3 |
| 新版 QUIC，2 连接 | 16 | 300/300 | 217.92 | 214.34 | 239.64 | 160.6 / 152.2 |
| 新版 QUIC，2 连接 | 32 | 300/300 | 98.85 | 1469.95 | 1570.65 | 160.1 / 155.4 |
| 新版 QUIC，4 连接 | 1 | 300/300 | 35.08 | 99.62 | 109.53 | 154.5 / 153.4 |
| 新版 QUIC，4 连接 | 4 | 300/300 | 144.01 | 99.36 | 108.16 | 155.6 / 160.8 |
| 新版 QUIC，4 连接 | 16 | 300/300 | 208.63 | 266.23 | 289.11 | 156.9 / 162.5 |
| 新版 QUIC，4 连接 | 32 | 300/300 | 106.77 | 1438.85 | 1869.88 | 164.5 / 157.5 |

## 3. 比值

| 并发 | 旧版 / QUIC×1 | QUIC×2 / QUIC×1 | QUIC×4 / QUIC×1 |
| ---: | ---: | ---: | ---: |
| 1 | 2.50× | 0.95× | 0.95× |
| 4 | 2.80× | 1.09× | 1.17× |
| 16 | 2.88× | 1.06× | 1.01× |
| 32 | 2.68× | 1.04× | 1.13× |

## 4. 怎么读

- **吞吐**：调优前旧版在本机回环快约 2.5–2.9 倍；调优后在回环/LAN 大 MTU 下见 §5.1，QUIC 已追平略优；WAN MTU 见 §5.2。多连接只在部分并发/轮次有 4–17% 提升，方向不稳定，不能按连接数线性扩展。
- **延迟**：1–16 并发旧版 p95 为 58–87 ms，新版单连接 94–198 ms；32 并发旧版 559 ms，新版单连接 1020 ms。多连接在 16 并发有时降低 p95，有时反而升高。
- **内存**：两端峰值 RSS 都在约 144–165 MiB，多连接没有显著抬高内存；4 连接客户端在 16 并发约 162.5 MiB。
- **成功/错误**：所有格 300/300，0 错误。

## 5. 吞吐差距归因（调优前）

> 本节是 1350 B、单连接、单服务端 EventLoop 的基线。之后的调优与复测见 §5.1：16 KiB 载荷 + 2 连接 + 2 个服务端 EventLoop 在回环/LAN 大 MTU 下已达 628.2 Mbps，与旧版持平略优；WAN MTU 结果见 §5.2。

用 [profile_remote.py](../scripts/profile_remote.py) 在远端读 `/proc/<pid>/stat` 与线程 stat。为排除 JIT 编译干扰，先跑 1500 请求预热，再采 1000 请求，16 并发、128 KiB：

| 实现 | 吞吐 Mbps | 服务端核 | 客户端核 | 合计核 | Mbps / 核 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 旧版 0.4.1 TLS/TCP | 588.37 | 0.734 | 0.975 | 1.709 | 344.3 |
| 新版 QUIC×1 | 242.03 | 0.661 | 0.706 | 1.367 | 177.0 |

旧版吞吐约为新版 2.43 倍，CPU 总量只多约 25%；按每 Mbps 折算，QUIC 的 CPU 成本约为旧版的 **1.95 倍**。此前未预热的长跑（QUIC 125 / 旧版 242 Mbps）把 JIT 编译成本算进了窗口，绝对值偏低；预热后差距方向不变。主因不是旧版多用了核，而是 **QUIC 每字节的用户态逐包成本更高**：128 KiB 拆成约 97 个 1350 B 包，每包都要用户态接收、quiche 解析/解密、Netty 流交付、本地 TCP 写入和 UDP `sendto`；旧版 TLS/TCP 交给内核 TCP，按 16 KiB 级别批量处理。

火焰图（服务端，1000 请求，1500 预热，EventLoop 内占比；完整文件见 [flame/server.svg](flame/server.svg)、[flame/server.png](flame/server.png)）：

| 类别 | 服务端 | 客户端 |
| --- | ---: | ---: |
| 本地 TCP 写 `__write` | 31.6% | 29.6% |
| Netty QUIC Java（头解析、流交付、pipeline） | 22.2% | 22.8% |
| QUIC UDP 发送 `sendto` | 17.5% | 17.4% |
| quiche 原生接收（解密、解析、流拷贝） | 15.4% | 14.1% |
| Netty pipeline / buffer | 5.6% | 6.1% |
| UDP 接收 `recvfrom` | 1.9% | 2.2% |
| quiche 原生发送 | 1.2% | 1.8% |

包含式看，UDP 收包 → quiche → 流 → 本地 TCP 写的接收路径占服务端 67.8%、客户端 69.8%；发送/ACK 路径占 15.5% / 16.6%。AES-GCM 微基准显示纯 AEAD 只占总 CPU 约 4%，quiche 原生接收的 15% 里还包含包头解析、流重组和拷贝。因此主要成本是 **逐包系统调用、Netty 逐包处理和内存拷贝**，不是加密；去掉内置 TLS 只能影响其中几个百分点。

次要因素：

- 调优前服务端 QUIC 只有一个 UDP socket/EventLoop，所有连接在该线程串行，放大排队和尾延迟；旧版数据面有多个 EventLoop/MUX 池。当前 `ioThreads>1` 已可用 `SO_REUSEPORT` 按 EventLoop 分担。
- 远端 `net.core.rmem_max = 212992`，代码请求的 4 MiB UDP 接收缓冲被内核截断。冷启动 3×100：默认缓冲 98.59 Mbps / p95 526.7 ms / `Udp.RcvbufErrors +692`；临时把 `rmem_max`、`wmem_max` 提到 4194304 后 108.25 Mbps / p95 451.6 ms / `+0`。缓冲约值 10%，不改变数量级，实验后已恢复 212992。
- path stats（500 ms 采集，本身有开销）显示 cwnd 约 168–303 KiB 且有丢包/重传，符合 CUBIC 回退特征；旧版 TCP `tcp_rmem` 上限 6 MiB，缓冲压力小。

影响排序：**逐包用户态收发（主因） > 单 EventLoop 串行与拥塞窗口/丢包（次因） > UDP 接收缓冲上限（再次）**。原始数据见 [remote-warm-benchmark.json](remote-warm-benchmark.json)、[remote-cpu-profile-long.json](remote-cpu-profile-long.json)、[remote-cpu-profile.json](remote-cpu-profile.json)，火焰图原始栈见 [flame/server.collapsed](flame/server.collapsed)、[flame/client.collapsed](flame/client.collapsed)。

### 5.1 调优后复测

部署侧持久设置 `net.core.rmem_max=4194304`、`wmem_max=4194304`、`netdev_max_backlog=16384`；同负载、同预热从单连接基线逐项叠加：

| 配置 | 吞吐 Mbps | p95 ms | 合计核 | Mbps / 核 | 相对上一行 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 旧版 0.4.1 TLS/TCP（对照） | 605.1 | 95.6 | 1.716 | 352.6 | — |
| QUIC 基线：1 连接 / `ioThreads=1` / `tcpChunk=16K` / `maxDatagram=1350` | 256.4 | 181.7 | 1.451 | 176.7 | — |
| + 2 连接 + 服务端 `ioThreads=2` | 270.9 | 173.9 | 1.540 | 175.9 | +5.7% |
| + `tcpChunk=64K` | 266.7 | 179.0 | 1.566 | 170.3 | −1.6%（噪声） |
| + `maxDatagram=1452` | 299.6 | 175.1 | 1.581 | 189.5 | +12.3% |
| + `maxDatagram=8192` | 498.6 | 117.2 | 1.632 | 305.5 | +66.4% |
| + `maxDatagram=16384` | 628.2 | 95.3 | 1.608 | 390.7 | +26.0% |

- 服务端 2 个 EventLoop 通过 `SO_REUSEPORT` 分担连接，相邻轮次约 +6%，不同轮次约 0–13%；2 核上方向为正但不能线性外推。JDK 11/Windows 不支持该选项。
- `tcpChunk` 16K→64K 无实质变化，批量写不是该负载瓶颈，但 40 MiB 背压 E2E 通过。
- 大 UDP 载荷是决定性因素：128 KiB 从约 97 个 1350 B 包降到约 8 个 16 KiB 包，逐包 `recvfrom`/`sendto`/quiche/Netty 处理次数同比例下降；`maxDatagram=32768` 反而回落到 536.5 Mbps。
- 调优后在回环/LAN 大 MTU 下 QUIC 与旧版基本持平并略优：628.2 vs 605.1 Mbps（+3.8%），390.7 vs 352.6 Mbps/核（+10.8%），p95 95.3 vs 95.6 ms；WAN 必须使用 1350/1452，不能外推这组数字。2 vCPU 与其他容器争用明显，16 KiB 同配置重复轮次约 540–628 Mbps；表中相邻轮次对照用于方向判断，容量需多轮复核。
- 16 KiB/8 KiB 只适用于回环或 MTU ≥ 16 KiB 的 LAN；WAN 必须使用 1350/1452，且两端同时配置，否则会 IP 分片。公网未验证。

原始数据：[remote-tuned-baseline-legacy.json](remote-tuned-baseline-legacy.json)、[remote-tuned-1350-c16.json](remote-tuned-1350-c16.json)、[remote-tuned-1350-c64.json](remote-tuned-1350-c64.json)、[remote-tuned-1452-c64.json](remote-tuned-1452-c64.json)、[remote-tuned-8192-c64.json](remote-tuned-8192-c64.json)、[remote-tuned-16384-c64.json](remote-tuned-16384-c64.json)。

### 5.2 WAN MTU + netem 复测

把 `lo` MTU 固定为 1500 并用 `tc netem` 加时延/丢包后，结论明显不同：

- 干净链路、32 并发、128 KiB：RTT 0/40/80/160 ms 时旧版 TCP 为 505.6/133.8/68.5/34.3 Mbps，QUIC 1452 为 201.1/91.8/54.4/27.2 Mbps；旧版快 1.3–2.5 倍。16 并发、≥80 ms 时两者接近持平。
- 丢包（RTT 80 ms、8 并发）：0.5% 丢包 QUIC 13.2 vs 旧版 5.3 Mbps；1% 丢包 QUIC 10.1 vs 旧版 3.2 Mbps；旧版在 1% 丢包、16 并发下超过 10 分钟未完成。此后压测脚本已加入默认 30 s 的单请求硬超时，后续轮次会记录 `timeout` 并继续。
- 大 `maxDatagram` 在 MTU 1500 下会 IP 分片，8192/16384 的 CPU 约为 1452 的 2.5 倍而吞吐更低。

因此：回环/LAN 大 MTU 下 QUIC 可与 TCP 持平略优；WAN MTU 干净链路上 TCP 仍更快；丢包链路下 QUIC 更好。完整数据见 [wan-comparison.md](wan-comparison.md) 和 [wan-summary.json](wan-summary.json)。

## 6. 边界

- 这是同机回环，不是公网 WAN；2 vCPU 上服务端、客户端、Python 回显和压测端互相争用 CPU。16 KiB `maxDatagram` 依赖回环 MTU 65536，不能直接外推到以太网/WAN。
- 旧版数据面使用多个 EventLoop/MUX 池；调优前 Netty QUIC 服务端所有连接共用一个 UDP socket/EventLoop。当前 `ioThreads>1` 可用 `SO_REUSEPORT` 按 EventLoop 分担，但要求 Linux + JDK 17；一条连接仍固定在一个 EventLoop 上。
- 同机早期单轮 100 请求曾测得旧版 16 并发 209.14 Mbps，本轮 3×100 为 595.76 Mbps，绝对值波动很大；表内只用于同一轮横向比较，不能当作容量承诺。
- 生产机只对公网开放 UDP 9090，且被既有服务占用；旧版使用 TCP 控制/工作端口，公网没有公平入口，因此本轮未做公网新旧对照。
