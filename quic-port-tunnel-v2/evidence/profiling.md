# 吞吐与耗时剖析

> 本文件是 Windows 20 逻辑核本机回环的早期剖析。远端 2 vCPU 上预热后的 CPU/Mbps 对照与火焰图结论不同：调优前 QUIC 的 CPU 成本约为旧版 1.95 倍，主要花在逐包系统调用/Netty 处理而非加密，见 [verification.md](verification.md) §4.8–§4.9 和 [remote-comparison.md](remote-comparison.md) §5。按该结论把 `maxDatagram` 提到 8/16 KiB、服务端 `ioThreads=2`、`tcpChunk=64K` 后，128 KiB 从约 97 个 QUIC 包降到约 8 个，复测达 628.2 Mbps / 1.608 核，与旧版 605.1 Mbps / 1.716 核持平略优，见验收 §4.10。本机多核环境下旧版可扩展到 5–8 个 EventLoop；2 vCPU 上服务端多 EventLoop 收益约 0–13%，逐包成本更主要。

## 1. 方法与条件

- 本机回环：Windows 11，i7-13650HX（14 核 / 20 逻辑核），JDK 11.0.24，Netty 4.2.18。
- 负载：128 KiB 双向长度前缀回显，每个请求新建访客 TCP 连接；每组 600 个请求。
- CPU：`GetProcessTimes` 取服务端/客户端/压测进程的用户态+内核态时间；同时用 `jcmd Thread.print` 的 `cpu=` 字段取线程级增量。
- 热点：IntelliJ 自带的 async-profiler（1 ms，`event=cpu`）附加到服务端和客户端，采集 collapsed 栈。
- RTT：本机 UDP 延迟代理，单向 67 ms（实测 RTT 约 153 ms）。代理和两端 UDP socket 使用 4 MiB 缓冲；放大缓冲前后的对比使用同一个代理。
- JFR 在本项目不可用：`-Djava.io.tmpdir` 是中文路径时 JFR 录制 0 字节；改用 async-profiler。

原始数据：

- [profile-loopback.json](profile-loopback.json)
- [rtt-pathstats-before-buffer.json](rtt-pathstats-before-buffer.json)
- [rtt-pathstats-after-buffer.json](rtt-pathstats-after-buffer.json)

## 2. 回环：CPU 去了哪里

本轮 600 请求、128 KiB：

| 实现 | 并发 | 成功 | Mbps | p95 ms | 服务端 CPU 核 | 客户端 CPU 核 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| QUIC | 4 | 600/600 | 278.2 | 46.0 | 1.57 | 1.28 |
| QUIC | 16 | 599/600 | 323.7 | 140.3 | 0.96 | 1.16 |
| 旧版 0.4.1 | 4 | 600/600 | 437.4 | 18.6 | 2.80 | 2.05 |
| 旧版 0.4.1 | 16 | 578/600 | 1284.1 | 31.7 | 4.17 | 3.24 |

QUIC 在多次运行中处于 280–400 Mbps 区间，波动来自笔记本功耗/后台负载，趋势不变。

**线程级观察。** 稳态时数据面只落在 `multiThreadIoEventLoopGroup-2-1`：

- 服务端 EventLoop 约 0.9–1.0 核；客户端 EventLoop 约 0.9–1.1 核。
- 业务池线程在稳态数据转发中为 0；只有建连接准备/`Invoker` 时有短暂工作。
- 进程总 CPU 高于 EventLoop，是因为 C2 编译线程和 GC 线程；长跑后 JIT 稳定，EventLoop 占比上升。

**async-profiler 事件循环独占归因（c=4）：**

| 类别 | 服务端 | 客户端 |
| --- | ---: | ---: |
| QUIC 接收（quiche recv + 流交付） | 52.9% | 43.8% |
| QUIC 发送（quiche send + flush） | 9.7% | 18.3% |
| 开流/本地连接/OPEN_OK | 5.5% | 7.6% |
| Netty pipeline / buffer | 3.8% / 3.2% | 2.0% / 2.1% |
| Leg 读写与预算 | 2.5% | 2.3% |
| Selector | 3.6% | 2.1% |
| 其他（JIT/解释器/未归类） | 15.9% | 18.3% |

c=16 的分布类似：QUIC 接收约 49–60%，发送约 3–10%，开流约 6–7%，Leg/预算约 1–4%。

**结论：**

1. 转发逻辑本身很便宜：`Leg` 读写、预算、`HashMap`、指标合计约 5–10%，不是瓶颈。
2. 主要成本是**用户态 QUIC 的收包/发包**：quiche 解密/解析、Netty QUIC header 解析、native 到 ByteBuf 的交付，占 EventLoop 的 60–75%。
3. 单连接只有一个 EventLoop，每秒约处理 3.0–3.6 万个 1350 字节 QUIC 包，约 30 µs/包；吞吐上限约 300–400 Mbps。
4. 旧版不是每字节更省 CPU：按“CPU 秒/Gbit”算，两者接近；旧版的优势是使用 5–8 个核（多 EventLoop/MUX 池），QUIC 只能用约 2 个核（每端 1 个 EventLoop）。因此差距来自**并行度**，不是转发实现。

## 3. 134 ms RTT：时间花在拥塞窗口，不是应用窗口

同一延迟代理，c=16、128 KiB：

| 配置 | Mbps | p95 ms | cwnd 峰值 | 丢包/重传 | 交付速率 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 默认 UDP 缓冲 | 11.9–14.3 | 2.9–4.1 s | 220–350 KiB | 303–1081 | 0.7–1.9 MB/s |
| 两端 UDP 缓冲 4 MiB | 56.7–58.1 | 0.63–0.67 s | 约 1.10 MiB | 0 | 6.7–7.1 MB/s |

缓冲放大后，c=1 / c=4 / c=16 分别约 4.18 / 16.36 / 56.7–58.1 Mbps。

**关键关系：**

```text
吞吐 ≈ cwnd / RTT
1.10 MiB / 0.153 s ≈ 7.2 MB/s ≈ 57.6 Mbps
0.34 MiB / 0.153 s ≈ 2.2 MB/s ≈ 17.6 Mbps
```

与应用参数对照：

- 每流 128 KiB、连接 4 MiB 的流控窗口在 c=16 时需求约 2 MiB，但实测 cwnd 只有 0.22–1.10 MiB。
- 之前把流窗口调到 1 MiB、连接窗口调到 32 MiB 没有改变平台，因为**瓶颈不在应用流控窗口，而在 QUIC 拥塞窗口**。
- 默认 UDP 接收缓冲在高并发突发下丢包，CUBIC 退避后 cwnd 长期停在 200–350 KiB；4 MiB 缓冲吸收突发后丢包归零，cwnd 才能爬到 1.1 MiB。
- c=1 仍受慢启动和 128 KiB 流窗口限制（4.18 Mbps），c=4 约 16 Mbps，c=16 才把连接级 cwnd 用起来。

注意：本地 UDP 延迟代理的突发性比 `netem` 更强，因此“默认缓冲”的绝对值可能比生产 netem 的 25 Mbps 更低；但同一代理下 4 MiB 缓冲带来的 4–5 倍提升是受控对比，方向明确。生产机还需用 `net.core.rmem_max` / `wmem_max` 验证实际生效值。

## 4. 建议

按收益排序：

1. **给 QUIC 的 UDP socket 设置 4 MiB `SO_RCVBUF` / `SO_SNDBUF`**。Linux 上 `SO_RCVBUF` 会被 `net.core.rmem_max` 截断，需要同时检查/调整 sysctl；Windows 上当前实测有效。
2. **提高数据面并行度**。当前 `Runtime` 只有一个 EventLoop，`execute()` 和所有会话/MUX 状态都绑定它；单个 QUIC 连接的所有流只能用一个核。可选：
   - 多 EventLoop + 每连接固定到某个 loop（多客户端可扩展）；
   - 单个客户端使用多条 QUIC 连接（单客户端突破单核上限，但需要连接池和 streamId 分片）；
   - 把 QUIC 加解密/封包移出 EventLoop（Netty 原生接口不直接支持）。
3. **拥塞控制**。4 MiB 缓冲后 cwnd 可到 1.1 MiB；若还能选择 BBR 或更大的初始 cwnd，可进一步缩短高 RTT 下的爬升时间。Netty 4.2.18 没有暴露 CC 选择，需要改 native quiche 配置。
4. **减少包处理次数**。当前每 128 KiB 约 97 个 1350 字节包；可评估 GRO/GSO、增大 UDP 批量读、调整 `maxMessagesPerRead`。`tcpChunk` 从 16 KiB 调到 64 KiB 在 RTT 测试中没有明显变化，说明应用读批量不是主因。
5. **压测端换成编译型负载生成器**。Python 压测进程在 1.2 Gbps 旧版下已占约 1.5–1.9 核，GIL 会干扰高并发对照；QUIC 的 300–400 Mbps 区间影响较小，但做最终容量结论时应排除。

## 5. 当前代码状态

- `NettyServer` / `NettyClient` 已临时加入 4 MiB `SO_RCVBUF` / `SO_SNDBUF`；`scripts/test.ps1` 20 项 PASS。
- `ClientSession` / `ServerSession` 加入了仅在 `-Dtunnel.pathstats.ms` 下启用的路径统计输出；默认关闭，不影响正常运行。
- 分析脚本：`scripts/profile_benchmark.py`（CPU/线程/async-profiler）、`scripts/rtt_profile.py`（本地 RTT 代理与 path stats）。
