# QUIC 数据路径火焰图（远端 2 vCPU）

- 机器：腾讯云 Ubuntu，2 vCPU（AES-NI），OpenJDK 17.0.21.1，Python 3.12.3。
- 负载：128 KiB 双向长度前缀回显，16 并发，每个请求新建访客 TCP 连接；先跑 1500 请求预热，再采 1000 请求。
- 采集：async-profiler 4.6，`event=cpu`，1 ms，`--cstack dwarf -F mixed`，分别附加到服务端和客户端；采集窗口吞吐 234.24 Mbps，p95 210.73 ms。
- 文件：
  - `server.svg` / `server.png`、`client.svg` / `client.png`：火焰图。
  - `server.collapsed`、`client.collapsed`：async-profiler collapsed 栈，可用 FlameGraph 重新渲染。
  - `flame-report.json`：进程参数、吞吐/延迟、采样文件信息。
- 方法脚本：[scripts/flame_remote.py](../../scripts/flame_remote.py)。

## EventLoop 内占比（叶子帧）

| 类别 | 服务端 | 客户端 |
| --- | ---: | ---: |
| 本地 TCP 写 `__write` | 31.6% | 29.6% |
| Netty QUIC Java（头解析、流交付、pipeline） | 22.2% | 22.8% |
| QUIC UDP 发送 `sendto` | 17.5% | 17.4% |
| quiche 原生接收（解密、解析、流拷贝） | 15.4% | 14.1% |
| Netty pipeline / buffer | 5.6% | 6.1% |
| UDP 接收 `recvfrom` | 1.9% | 2.2% |
| quiche 原生发送 | 1.2% | 1.8% |

包含式：`QuicheQuicCodec.channelRead`（UDP 收包 → quiche → 流 → 本地 TCP 写）占服务端 67.8%、客户端 69.8%；`QuicheQuicCodec.flushNow` 占 15.5% / 16.6%。纯 AES-GCM 微基准约占总 CPU 4%，quiche 原生 15% 中还包括包头解析、流重组和拷贝。

结论：主要成本是逐包系统调用、Netty QUIC 逐包处理和内存拷贝，不是 AEAD。去掉内置 TLS 只能影响几个百分点。
