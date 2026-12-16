# 实施任务（SDD-04）

执行规则：任务按依赖顺序实现；每完成一项，先跑对应单元/集成测试，再把命令与结果写入 `evidence/verification.md`。未通过验收的任务不得标记完成。代码中的关键类注释标注需求编号，便于追踪。

| 任务 | 需求 | 交付 | 验收 | 测试层 |
| --- | --- | --- | --- | --- |
| T01 协议 | R02 | `MappingSpec`、`ControlMessage`、`Open`、`OpenResult`、`DatagramHeader`、`Codec`、`ErrorCode` | 黄金样例逐字节一致；拆帧/粘帧/超长/版本/非法 UTF-8/尾随内容拒绝；握手尾字节保序移交 | 单元 |
| T02 装配与身份 | R01 | `Invoker`、`Filter`、`FilterProvider`、`Settings`、`Runtime`、`Tls`、`NettyClient`、`NettyServer` | 过滤器顺序/重名/未知名称/双调用检查；TLS 公钥固定、ALPN 匹配、身份持久化 | 单元 + 集成 |
| T03 静态注册 | R03 | `BindingRegistry`、`PortBinding`、`ServerSession` 注册事务、`SessionRegistry` | 权限、DATAGRAM、冲突、OS bind 失败整批回滚；同号 TCP/UDP；OPEN 早于 REGISTER_OK | 单元 + 集成 + 全链路 |
| T04 TCP 主路径 | R04 | `DispatchHandler`、`MuxPool`、`Mux`、`TcpMux`、`TcpVisitor` | 并发访客隔离、主动欢迎语、半关闭、目标拒连、容量满、建连超时、池满释放 | 集成 + 全链路 |
| T05 TCP 背压 | R05 | 四段手动读循环、16 KiB 批次、16 MiB 会话预算、写水位、暂停指标 | 上传/下载各 40 MiB 停读可观察近端与远端暂停；恢复后 SHA-256 一致；反向和其他流可推进 | 压力 + 全链路 |
| T06 UDP | R06 | `UdpMux`、`UdpAssociation`、`DatagramHeader`、`DatagramSender`、`DatagramAdmission` | 双访客隔离、空包、超长计数、关联超时重建、关联/会话预算、native 队满计数且不补发 | 单元 + 集成 + 全链路 |
| T07 生命周期 | R07 | 心跳、时间轮、退避重连、排空、代次校验、条件释放 | 杀进程/断网/心跳超时/注册中途失败/迟到回调/池满清理后归零；新会话重占端口 | 集成 + 全链路 |
| T08 观测与基准 | R08 | 指标、结构化日志、基准脚本、验收记录 | 两端可按 sessionId/streamId/mappingId 关联；旧版与新版同负载、同并发、同回环条件报告吞吐/p95/p99/峰值内存 | 全链路 |
| T09 多连接并行 | R09 | `ClientPool`、按连接绑定 EventLoop、`sessionsPerClient`、`PortBinding` 端口组与成员轮询、服务端 `ioThreads`/`SO_REUSEPORT` 多 listener、`maxDatagram` 与批量读写、多连接基准 | N 条连接全部 READY；并发访客分布到多个会话；端口只绑定一次；非最后会话断开端口仍在、最后会话断开后释放；N=1 回归原行为；`ioThreads>1` 时至少两个 EventLoop 承担会话；同负载对比 1 条与 N 条连接吞吐/p95/p99/内存 | 单元 + 全链路 + 基准 |
| T10 本地观测面板 | R10 | `Settings.Panel`、`panel` 包、客户端/服务端快照源、HTTP/SSE 服务、classpath 静态页面、`PanelTest`、`scripts/panel.py` | 未配置不监听；默认回环；非回环无 token 启动失败；401/404/405/304/gzip/SSE 正确；快照含映射/权限/会话/绑定且无凭据；20 并发轮询 + 2 SSE 下既有转发用例通过；页面 360 px 可用 | 单元 + 全链路 |

## 顺序与独立验证

1. T01 完成后先冻结编号与样例，后续两端共用。
2. T02 完成后可以只跑真 QUIC 登录，不涉及端口发布。
3. T03 完成后跑注册回滚测试，再进入 TCP 数据面。
4. T04 完成后必须同时验证“OPEN 可先到”和“REGISTER_OK 才报告就绪”。
5. T05 必须在 T04 的真实回环上做停读实验，不以单元测试代替。
6. T06 依赖 T03 的 UDP 注册和 T05 的预算工具。
7. T07 覆盖所有异步迟到路径，最后跑进程级故障注入。
8. T08 只使用最终版本和基线版本的原始样本，不手填数字。
9. T09 先在 N=1 上回归全部旧用例，再开 N>1 验证端口组、会话分布和端口释放，最后跑同条件 1 条/多条连接基准。
10. T10 先冻结 HTTP/快照 schema 与脱敏字段，再实现服务端与页面；`PanelTest` 覆盖协议细节，全链路在 QUIC 与 TCP 两种传输下各跑一次，并保留实际快照样本。
